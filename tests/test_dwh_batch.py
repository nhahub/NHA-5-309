"""Spark batch -> star schema tests. A real Spark run on synthetic Olist data; expected values are recomputed
independently with pandas straight from the CSV files, so the checks do not just echo the code under test."""
import glob
import json
import os

import pandas as pd
import pytest

from src.sc import dwh_model as M

FULL, INCR = "b_full", "b_incr"


@pytest.fixture(scope="session")
def dwh(olist_dir, tmp_path_factory):
    import dwh_build
    base = tmp_path_factory.mktemp("dwh")
    common = ["--base", "file://" + olist_dir, "--staging-root", "file://" + str(base / "staging"),
              "--export-dir", str(base / "export"), "--report-dir", str(base / "reports"),
              "--state-file", str(base / "state.json")]
    assert dwh_build.main(common + ["--mode", "full", "--batch-id", FULL, "--commit-watermark"]) == 0
    assert dwh_build.main(common + ["--mode", "incremental", "--lookback-days", "30", "--batch-id", INCR]) == 0
    return {"base": base, "raw": os.path.join(olist_dir, "raw"), "cleaned": os.path.join(olist_dir, "cleaned"),
            "export": str(base / "export"), "state": str(base / "state.json"), "common": common}


def table(dwh, batch, name) -> pd.DataFrame:
    files = glob.glob(os.path.join(dwh["export"], batch, name, "*.parquet"))
    return pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)


def manifest(dwh, batch):
    return json.load(open(os.path.join(dwh["export"], batch, "manifest.json")))


# ------------------------------------------------------------------------- independent expectations
def expected_items(dwh) -> pd.DataFrame:
    it = pd.read_csv(os.path.join(dwh["raw"], "olist_order_items_dataset.csv"), dtype={"order_item_id": "Int64"})
    it["price"] = pd.to_numeric(it["price"], errors="coerce")
    it["freight_value"] = pd.to_numeric(it["freight_value"], errors="coerce")
    orders = set(pd.read_csv(os.path.join(dwh["cleaned"], "olist_orders_cleaned.csv"))["order_id"])
    ok = it[(it.price > 0) & (it.freight_value >= 0) & it.order_id.isin(orders)]
    return ok.drop_duplicates(["order_id", "order_item_id"])


def test_full_batch_is_valid_and_matches_registry(dwh):
    m = manifest(dwh, FULL)
    assert m["validation"]["FAIL"] == 0 and m["validation"]["PASS"] > 60
    for name in M.LOAD_ORDER:
        df = table(dwh, FULL, name)
        assert list(df.columns) == M.TABLES[name].col_names, name
        assert len(df) == m["rows"][name]


def test_reject_trail_matches_injected_dirty_rows(dwh):
    r = manifest(dwh, FULL)["rejected_by_reason"]
    assert r["items.duplicate_key"] == 3 and r["items.invalid_price"] == 1 and r["items.invalid_freight"] == 1
    assert r["items.orphan_order_id"] == 1
    assert r["customers.duplicate_key"] == r["sellers.duplicate_key"] == r["products.duplicate_key"] == 1


def test_sales_facts_equal_independent_pandas_calculation(dwh):
    exp = expected_items(dwh)
    f = table(dwh, FULL, "FACT_ORDER_ITEMS")
    assert len(f) == len(exp)
    assert float(f.PRICE.sum()) == pytest.approx(exp.price.sum(), abs=0.01)
    assert float(f.FREIGHT_VALUE.sum()) == pytest.approx(exp.freight_value.sum(), abs=0.01)
    assert (f.ITEM_TOTAL.astype(float) - f.PRICE.astype(float) - f.FREIGHT_VALUE.astype(float)).abs().max() < 0.006
    # shipments aggregate the same lines
    sh = table(dwh, FULL, "FACT_SHIPMENTS")
    assert float(sh.ITEMS_VALUE.sum()) == pytest.approx(exp.price.sum(), abs=0.01) and sh.ITEM_COUNT.sum() == len(exp)


def test_delivery_kpis_equal_independent_pandas_calculation(dwh):
    o = pd.read_csv(os.path.join(dwh["cleaned"], "olist_orders_cleaned.csv"))
    dlv = pd.to_datetime(o.order_delivered_customer_date)
    est = pd.to_datetime(o.order_estimated_delivery_date)
    delivered = (o.order_status == "delivered") & dlv.notna() & est.notna()
    late = delivered & (dlv.dt.normalize() > est.dt.normalize())
    sh = table(dwh, FULL, "FACT_SHIPMENTS")
    assert len(sh) == o.order_id.nunique()
    assert int(sh.IS_DELIVERED.sum()) == int(delivered.sum())
    assert int(sh.IS_LATE.sum()) == int(late.sum()) > 0
    d = (dlv.dt.normalize() - pd.to_datetime(o.order_purchase_timestamp).dt.normalize()).dt.days[delivered]
    assert float(sh.DELIVERY_DAYS.dropna().mean()) == pytest.approx(float(d.mean()), abs=1e-6)


def test_unknown_members_and_orphans(dwh):
    for name in M.DIM_ORDER:
        assert (table(dwh, FULL, name)[M.TABLES[name].pk[0]] == M.UNKNOWN_KEY).sum() == 1, name
    items = table(dwh, FULL, "FACT_ORDER_ITEMS")
    assert (items.PRODUCT_KEY == M.UNKNOWN_KEY).sum() == manifest(dwh, FULL)["informational"]["items_unknown_product"] == 1


def test_referential_integrity_independently_checked(dwh):
    tabs = {n: table(dwh, FULL, n) for n in M.LOAD_ORDER}
    for name, t in tabs.items():
        for col, parent, pcol in M.TABLES[name].fks:
            assert t[col].notna().all(), (name, col)
            assert set(t[col]) <= set(tabs[parent][pcol]), (name, col)
        assert not t.duplicated(list(M.TABLES[name].pk)).any(), name


def test_orders_without_items_are_kept_in_shipments(dwh):
    sh = table(dwh, FULL, "FACT_SHIPMENTS")
    assert (sh.ITEM_COUNT == 0).sum() > 0                      # cancelled / unavailable orders are not lost


def test_incremental_slice_is_smaller_but_complete(dwh):
    full, inc = table(dwh, FULL, "FACT_SHIPMENTS"), table(dwh, INCR, "FACT_SHIPMENTS")
    wm = json.load(open(dwh["state"]))["last_purchase_ts"]
    since = pd.Timestamp(wm) - pd.Timedelta(days=30)
    expected = full[pd.to_datetime(full.PURCHASE_TS).dt.tz_localize(None) >= since]   # Spark session TZ = UTC
    assert 0 < len(inc) < len(full) and len(inc) == len(expected)
    assert set(inc.SHIPMENT_KEY) == set(expected.SHIPMENT_KEY)
    m = manifest(dwh, INCR)
    assert m["mode"] == "incremental" and m["since"] and m["validation"]["FAIL"] == 0
    # dimensions are always complete
    assert len(table(dwh, INCR, "DIM_CUSTOMER")) == len(table(dwh, FULL, "DIM_CUSTOMER"))
    # facts of the slice are identical to the same rows of the full load (hash-stable => MERGE can skip them)
    a = inc.set_index("SHIPMENT_KEY").ROW_HASH
    b = full.set_index("SHIPMENT_KEY").ROW_HASH.loc[a.index]
    assert (a == b).all()


def test_first_incremental_run_without_state_is_a_full_load(dwh, tmp_path):
    import dwh_state
    assert dwh_state.since("incremental", 30, str(tmp_path / "none.json")) is None


def test_watermark_never_moves_backwards(tmp_path):
    import dwh_state
    p = str(tmp_path / "w.json")
    dwh_state.advance("2018-05-01 10:00:00", "b1", p)
    assert dwh_state.advance("2018-01-01 00:00:00", "b2", p)["last_purchase_ts"] == "2018-05-01 10:00:00"


def test_validator_detects_corruption(dwh):
    """Negative test: break the staged data on purpose; the validator must FAIL (not silently pass)."""
    import dwh_validate as V
    from pyspark.sql import SparkSession, functions as F
    spark = SparkSession.builder.master("local[1]").config("spark.ui.enabled", "false").getOrCreate()
    try:
        rd = lambda n: spark.read.parquet(os.path.join(dwh["export"], FULL, n))  # noqa: E731
        tabs = {n: rd(n) for n in M.LOAD_ORDER}
        counts = manifest(dwh, FULL)["source_counts"]
        assert V.summarize(V.validate(tabs, counts))["FAIL"] == 0
        bad = dict(tabs)
        bad["FACT_ORDER_ITEMS"] = tabs["FACT_ORDER_ITEMS"].withColumn(
            "PRODUCT_KEY", F.when(F.col("ORDER_ITEM_ID") == 1, F.lit(123456789)).otherwise(F.col("PRODUCT_KEY")))
        bad["DIM_SELLER"] = tabs["DIM_SELLER"].unionByName(tabs["DIM_SELLER"].limit(1))        # duplicate PK
        bad["FACT_PAYMENTS"] = tabs["FACT_PAYMENTS"].limit(10)                                  # lost rows
        failed = {c for c, s, _ in V.validate(bad, counts) if s == "FAIL"}
        assert "FK FACT_ORDER_ITEMS.PRODUCT_KEY -> DIM_PRODUCT.PRODUCT_KEY" in failed
        assert "PK unique DIM_SELLER" in failed
        assert "reconcile rows payments: kept == fact" in failed
    finally:
        spark.stop()
