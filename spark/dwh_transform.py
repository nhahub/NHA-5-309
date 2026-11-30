"""Pure Spark transformations: source datasets -> cleaned datasets (+ reject trail) -> dimensions and facts.

No I/O happens here (see dwh_build.py), so every function can be unit-tested with small DataFrames.
Business rules are NOT re-implemented: delivery/late logic comes from `common.with_delivery_flags`
(shared with the Gold analytics jobs and mirrored by the streaming job).
"""
from __future__ import annotations

import os
import sys
from typing import Dict, List, Optional, Tuple

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructField, StructType

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import common as C  # noqa: E402
from src.sc import dwh_model as M  # noqa: E402

ORDER_STATUSES = {"created": 1, "approved": 2, "invoiced": 3, "processing": 4, "shipped": 5, "delivered": 6,
                  "canceled": 0, "unavailable": 0}
PAYMENT_TYPES = ["credit_card", "boleto", "voucher", "debit_card", "not_defined"]
PAYMENT_GROUP = {"credit_card": "card", "debit_card": "card", "boleto": "bank_slip", "voucher": "voucher"}


# --------------------------------------------------------------------------------------- helpers
def skey(*cols) -> "F.Column":
    """Deterministic 64-bit surrogate key from the natural key (see dwh_model docstring)."""
    return F.xxhash64(F.concat_ws("|", *[F.col(c).cast("string") if isinstance(c, str) else c.cast("string")
                                         for c in cols]))


def date_key(ts_col) -> "F.Column":
    c = F.col(ts_col) if isinstance(ts_col, str) else ts_col
    return F.coalesce(F.date_format(c, "yyyyMMdd").cast("int"), F.lit(M.UNKNOWN_KEY))


def _row_hash(cols: List[str]) -> "F.Column":
    return F.sha2(F.concat_ws("\u001f", *[F.coalesce(F.col(c).cast("string"), F.lit("\u2205")) for c in cols]), 256)


def conform(df: DataFrame, table: str, batch_id: str) -> DataFrame:
    """Add audit columns, select the registry columns in order and cast to the registry types.
    Fails loudly if a registry column is missing (schema drift is a bug, not something to paper over)."""
    t = M.TABLES[table]
    names = t.col_names
    if "BATCH_ID" in names:
        df = df.withColumn("BATCH_ID", F.lit(batch_id))
    if "ROW_HASH" in names:
        payload = [c for c in names if c not in set(t.pk) | {"ROW_HASH", "BATCH_ID"}]
        df = df.withColumn("ROW_HASH", _row_hash(payload))
    missing = [c for c in names if c not in df.columns]
    if missing:
        raise ValueError(f"{table}: transformation does not produce {missing}")
    return df.select(*[F.col(c).cast(M.spark_type(col.sf_type)).alias(c) for c, col in zip(names, t.columns)])


def _schema(table: str) -> StructType:
    from pyspark.sql.types import _parse_datatype_string
    return StructType([StructField(n, _parse_datatype_string(ty), True) for n, ty in M.spark_schema_cols(table)])


def unknown_member(spark: SparkSession, table: str, **values) -> DataFrame:
    """The -1 'Unknown' dimension row that orphan / missing foreign keys point to."""
    t = M.TABLES[table]
    row = tuple(values.get(c, M.UNKNOWN_KEY if c == t.pk[0] else None) for c in t.col_names)
    return spark.createDataFrame([row], _schema(table))


# --------------------------------------------------------------------------------------- cleaning
def triage(df: DataFrame, table: str, keys: List[str], rules: List[Tuple["F.Column", str]]
           ) -> Tuple[DataFrame, DataFrame]:
    """Split a dataset into (kept, rejected).  Rejected rows carry the first failing rule's reason;
    after the rules, only the first row per natural key survives ('duplicate_key' for the rest)."""
    cols = df.columns
    reason = F.lit(None).cast("string")
    for bad, why in reversed(rules):
        reason = F.when(bad, F.lit(why)).otherwise(reason)
    df = df.withColumn("_reason", reason)
    w = Window.partitionBy(*keys).orderBy(F.col("_reason").isNull().desc(), F.monotonically_increasing_id())
    df = (df.withColumn("_rn", F.row_number().over(w))
            .withColumn("_reason", F.when(F.col("_reason").isNull() & (F.col("_rn") > 1), F.lit("duplicate_key"))
                                    .otherwise(F.col("_reason"))))
    return df.filter("_reason IS NULL").select(*cols), _rejects(df.filter("_reason IS NOT NULL"), table, keys, cols)


def _rejects(bad: DataFrame, table: str, keys: List[str], cols: List[str]) -> DataFrame:
    return bad.select(F.lit(table).alias("source_table"), F.col("_reason").alias("reject_reason"),
                      F.concat_ws("|", *[F.col(k).cast("string") for k in keys]).alias("record_key"),
                      F.to_json(F.struct(*[F.col(c) for c in cols])).alias("record"))


def drop_orphans(df: DataFrame, parent: DataFrame, key: str, table: str, keys: List[str]
                 ) -> Tuple[DataFrame, DataFrame]:
    ok = df.join(parent.select(key).distinct(), key, "left_semi")
    bad = df.join(parent.select(key).distinct(), key, "left_anti").withColumn("_reason", F.lit(f"orphan_{key}"))
    return ok, _rejects(bad, table, keys, df.columns)


def clean_sources(src: Dict[str, DataFrame]) -> Tuple[Dict[str, DataFrame], DataFrame, Dict[str, int]]:
    """Return (clean datasets, union of all rejected rows, informational counters)."""
    isnull = lambda c: F.col(c).isNull()  # noqa: E731
    rej: List[DataFrame] = []
    out: Dict[str, DataFrame] = {}

    out["orders"], r = triage(src["orders"], "orders", ["order_id"], [
        (isnull("order_id") | isnull("customer_id") | isnull("order_status") | isnull("order_purchase_timestamp"),
         "missing_required_field"),
        (~F.col("order_status").isin(list(ORDER_STATUSES)), "invalid_order_status")])
    rej.append(r)
    out["customers"], r = triage(src["customers"], "customers", ["customer_id"], [
        (isnull("customer_id"), "missing_required_field")]); rej.append(r)
    out["sellers"], r = triage(src["sellers"], "sellers", ["seller_id"], [
        (isnull("seller_id"), "missing_required_field")]); rej.append(r)
    out["products"], r = triage(src["products"], "products", ["product_id"], [
        (isnull("product_id"), "missing_required_field")]); rej.append(r)
    out["translation"], r = triage(src["translation"], "translation", ["product_category_name"], [
        (isnull("product_category_name"), "missing_required_field")]); rej.append(r)

    items, r = triage(src["items"], "items", ["order_id", "order_item_id"], [
        (isnull("order_id") | isnull("order_item_id") | isnull("product_id") | isnull("seller_id"),
         "missing_required_field"),
        (isnull("price") | (F.col("price") <= 0), "invalid_price"),
        (isnull("freight_value") | (F.col("freight_value") < 0), "invalid_freight")])
    rej.append(r)
    out["items"], r = drop_orphans(items, out["orders"], "order_id", "items", ["order_id", "order_item_id"]); rej.append(r)

    pay, r = triage(src["payments"], "payments", ["order_id", "payment_sequential"], [
        (isnull("order_id") | isnull("payment_sequential") | isnull("payment_type"), "missing_required_field"),
        (isnull("payment_value") | (F.col("payment_value") < 0), "invalid_payment_value")])
    rej.append(r)
    out["payments"], r = drop_orphans(pay, out["orders"], "order_id", "payments", ["order_id", "payment_sequential"]); rej.append(r)

    rev, r = triage(src["reviews"], "reviews", ["review_id", "order_id"], [
        (isnull("review_id") | isnull("order_id"), "missing_required_field"),
        (isnull("review_score") | (F.col("review_score") < 1) | (F.col("review_score") > 5), "invalid_review_score")])
    rej.append(r)
    out["reviews"], r = drop_orphans(rev, out["orders"], "order_id", "reviews", ["review_id", "order_id"]); rej.append(r)
    out["geolocation"] = src["geolocation"].filter(F.col("geolocation_zip_code_prefix").isNotNull())

    rejected = rej[0]
    for r in rej[1:]:
        rejected = rejected.unionByName(r)

    # informational: kept rows whose dimension member is missing -> mapped to the Unknown member (-1)
    info = {
        "items_unknown_product": out["items"].join(out["products"].select("product_id"), "product_id", "left_anti").count(),
        "items_unknown_seller": out["items"].join(out["sellers"].select("seller_id"), "seller_id", "left_anti").count(),
        "orders_unknown_customer": out["orders"].join(out["customers"].select("customer_id"), "customer_id", "left_anti").count(),
    }
    return out, rejected, info


# --------------------------------------------------------------------------------------- dimensions
def dim_date(spark: SparkSession, dfs: List[Tuple[DataFrame, List[str]]], batch_id: str) -> DataFrame:
    """Calendar from the first day of the earliest month to the latest date in the data, plus the -1 member."""
    los, his = [], []
    for df, cols in dfs:
        r = df.agg(*[F.min(F.to_date(c)) for c in cols], *[F.max(F.to_date(c)) for c in cols]).first()
        los += [v for v in r[:len(cols)] if v is not None]
        his += [v for v in r[len(cols):] if v is not None]
    unk = conform(unknown_member(spark, "DIM_DATE", MONTH_NAME="Unknown", DAY_NAME="Unknown", YEAR_MONTH="Unknown"),
                  "DIM_DATE", batch_id)
    if not los:
        return unk
    lo, hi = min(los).replace(day=1), max(his)
    cal = (spark.range(1).select(F.explode(F.sequence(F.lit(lo), F.lit(hi), F.expr("interval 1 day"))).alias("d"))
           .select(F.date_format("d", "yyyyMMdd").cast("int").alias("DATE_KEY"), F.col("d").alias("FULL_DATE"),
                   F.dayofmonth("d").alias("DAY_OF_MONTH"), F.month("d").alias("MONTH_NUM"),
                   F.date_format("d", "MMMM").alias("MONTH_NAME"), F.quarter("d").alias("QUARTER_NUM"),
                   F.year("d").alias("YEAR_NUM"), F.date_format("d", "yyyy-MM").alias("YEAR_MONTH"),
                   F.weekofyear("d").alias("WEEK_OF_YEAR"), ((F.dayofweek("d") + 5) % 7 + 1).alias("DAY_OF_WEEK"),
                   F.date_format("d", "EEEE").alias("DAY_NAME"), F.dayofweek("d").isin(1, 7).alias("IS_WEEKEND")))
    return conform(cal, "DIM_DATE", batch_id).unionByName(unk)


def dim_geography(spark, clean: Dict[str, DataFrame], batch_id: str) -> DataFrame:
    g = clean["geolocation"].withColumn("z", F.col("geolocation_zip_code_prefix"))
    agg = g.groupBy("z").agg(F.avg("geolocation_lat").alias("LATITUDE"), F.avg("geolocation_lng").alias("LONGITUDE"),
                             F.count("*").alias("GEO_POINTS"))
    cnt = g.groupBy("z", "geolocation_city", "geolocation_state").count()
    w = Window.partitionBy("z").orderBy(F.col("count").desc(), F.col("geolocation_city").asc_nulls_last())
    top = (cnt.withColumn("rn", F.row_number().over(w)).filter("rn = 1")
              .select("z", F.col("geolocation_city").alias("CITY"), F.col("geolocation_state").alias("STATE")))
    geo = agg.join(top, "z")
    # zips that appear in customers / sellers but not in geolocation still get a row (no coordinates)
    extra = None
    for name, zc, cc, sc in (("customers", "customer_zip_code_prefix", "customer_city", "customer_state"),
                             ("sellers", "seller_zip_code_prefix", "seller_city", "seller_state")):
        e = (clean[name].filter(F.col(zc).isNotNull()).groupBy(F.col(zc).alias("z"))
             .agg(F.first(cc).alias("CITY"), F.first(sc).alias("STATE"))
             .join(geo.select("z"), "z", "left_anti")
             .select("z", F.lit(None).cast("double").alias("LATITUDE"), F.lit(None).cast("double").alias("LONGITUDE"),
                     F.lit(0).alias("GEO_POINTS"), "CITY", "STATE"))
        extra = e if extra is None else extra.unionByName(e)
    geo = geo.select("z", "LATITUDE", "LONGITUDE", "GEO_POINTS", "CITY", "STATE")
    geo = geo.unionByName(extra).dropDuplicates(["z"])
    geo = geo.select(skey("z").alias("GEOGRAPHY_KEY"), F.col("z").alias("ZIP_CODE_PREFIX"), "CITY", "STATE",
                     "LATITUDE", "LONGITUDE", "GEO_POINTS")
    unk = unknown_member(spark, "DIM_GEOGRAPHY", ZIP_CODE_PREFIX="UNKNOWN", CITY="Unknown", STATE="XX", GEO_POINTS=0)
    return conform(geo.unionByName(unk.select(*geo.columns)), "DIM_GEOGRAPHY", batch_id)


def geo_key(zip_col: str) -> "F.Column":
    return F.when(F.col(zip_col).isNull(), F.lit(M.UNKNOWN_KEY)).otherwise(skey(zip_col))


def dim_customer(spark, clean, batch_id):
    c = clean["customers"].select(
        skey("customer_id").alias("CUSTOMER_KEY"), F.col("customer_id").alias("CUSTOMER_ID"),
        F.col("customer_unique_id").alias("CUSTOMER_UNIQUE_ID"), F.col("customer_zip_code_prefix").alias("ZIP_CODE_PREFIX"),
        F.col("customer_city").alias("CITY"), F.col("customer_state").alias("STATE"),
        geo_key("customer_zip_code_prefix").alias("GEOGRAPHY_KEY"))
    unk = unknown_member(spark, "DIM_CUSTOMER", CUSTOMER_ID="UNKNOWN", CITY="Unknown", STATE="XX", GEOGRAPHY_KEY=M.UNKNOWN_KEY)
    return conform(c.unionByName(unk.select(*c.columns)), "DIM_CUSTOMER", batch_id)


def dim_seller(spark, clean, batch_id):
    s = clean["sellers"].select(
        skey("seller_id").alias("SELLER_KEY"), F.col("seller_id").alias("SELLER_ID"),
        F.col("seller_zip_code_prefix").alias("ZIP_CODE_PREFIX"), F.col("seller_city").alias("CITY"),
        F.col("seller_state").alias("STATE"), geo_key("seller_zip_code_prefix").alias("GEOGRAPHY_KEY"))
    unk = unknown_member(spark, "DIM_SELLER", SELLER_ID="UNKNOWN", CITY="Unknown", STATE="XX", GEOGRAPHY_KEY=M.UNKNOWN_KEY)
    return conform(s.unionByName(unk.select(*s.columns)), "DIM_SELLER", batch_id)


def dim_product(spark, clean, batch_id):
    p = clean["products"].join(F.broadcast(clean["translation"]), "product_category_name", "left")
    vol = F.col("product_length_cm") * F.col("product_height_cm") * F.col("product_width_cm")
    p = p.select(
        skey("product_id").alias("PRODUCT_KEY"), F.col("product_id").alias("PRODUCT_ID"),
        F.col("product_category_name").alias("CATEGORY_NAME_PT"),
        F.coalesce("product_category_name_english", "product_category_name", F.lit("unknown")).alias("CATEGORY_NAME_EN"),
        F.col("product_name_lenght").alias("NAME_LENGTH"), F.col("product_description_lenght").alias("DESCRIPTION_LENGTH"),
        F.col("product_photos_qty").alias("PHOTOS_QTY"), F.col("product_weight_g").alias("WEIGHT_G"),
        F.col("product_length_cm").alias("LENGTH_CM"), F.col("product_height_cm").alias("HEIGHT_CM"),
        F.col("product_width_cm").alias("WIDTH_CM"), vol.alias("VOLUME_CM3"),
        F.when(vol.isNull(), "unknown").when(vol <= 1000, "S").when(vol <= 8000, "M").when(vol <= 27000, "L")
         .otherwise("XL").alias("SIZE_CLASS"))
    unk = unknown_member(spark, "DIM_PRODUCT", PRODUCT_ID="UNKNOWN", CATEGORY_NAME_EN="unknown", SIZE_CLASS="unknown")
    return conform(p.unionByName(unk.select(*p.columns)), "DIM_PRODUCT", batch_id)


def dim_payment_type(spark, clean, batch_id):
    known = spark.createDataFrame([(t,) for t in PAYMENT_TYPES], "payment_type string")
    types = known.unionByName(clean["payments"].select("payment_type")).distinct()
    grp = F.create_map(*[x for kv in PAYMENT_GROUP.items() for x in (F.lit(kv[0]), F.lit(kv[1]))])[F.col("payment_type")]
    d = types.select(skey("payment_type").alias("PAYMENT_TYPE_KEY"), F.col("payment_type").alias("PAYMENT_TYPE"),
                     F.coalesce(grp, F.lit("other")).alias("PAYMENT_GROUP"))
    unk = unknown_member(spark, "DIM_PAYMENT_TYPE", PAYMENT_TYPE="unknown", PAYMENT_GROUP="unknown")
    return conform(d.unionByName(unk.select(*d.columns)), "DIM_PAYMENT_TYPE", batch_id)


def dim_order_status(spark, clean, batch_id):
    rows = [(s, st, s in ("delivered", "canceled", "unavailable"), s == "delivered") for s, st in ORDER_STATUSES.items()]
    d = spark.createDataFrame(rows, "ORDER_STATUS string, STATUS_STAGE int, IS_FINAL boolean, IS_SUCCESSFUL boolean")
    d = d.withColumn("ORDER_STATUS_KEY", skey("ORDER_STATUS"))
    unk = unknown_member(spark, "DIM_ORDER_STATUS", ORDER_STATUS="unknown")
    return conform(d.unionByName(unk.select(*d.columns)), "DIM_ORDER_STATUS", batch_id)


# --------------------------------------------------------------------------------------- facts
def _member_key(df, natural_col: str, member_df: DataFrame, member_col: str, alias: str):
    """Key of the dimension member, or -1 when the natural key is not in the dimension (late-arriving / orphan)."""
    m = member_df.select(F.col(member_col).alias("_m"), F.lit(True).alias("_hit")).distinct()
    j = df.join(F.broadcast(m), df[natural_col] == m["_m"], "left")
    return j.withColumn(alias, F.when(F.col("_hit"), skey(natural_col)).otherwise(F.lit(M.UNKNOWN_KEY))).drop("_m", "_hit")


def fact_shipments(clean, batch_id) -> DataFrame:
    o = C.with_delivery_flags(clean["orders"])
    cust = clean["customers"].select("customer_id", F.col("customer_zip_code_prefix").alias("_zip"))
    o = o.join(F.broadcast(cust), "customer_id", "left")
    # a customer is "known" when it exists in the cleaned customer dimension (even without a zip code)
    known = clean["customers"].select(F.col("customer_id").alias("_cid"), F.lit(True).alias("_known"))
    o = (o.join(F.broadcast(known), o["customer_id"] == known["_cid"], "left")
          .withColumn("CUSTOMER_KEY", F.when(F.col("_known"), skey("customer_id")).otherwise(F.lit(M.UNKNOWN_KEY)))
          .drop("_cid", "_known"))
    it = clean["items"].groupBy("order_id").agg(F.count("*").alias("ITEM_COUNT"), F.sum("price").alias("ITEMS_VALUE"),
                                               F.sum("freight_value").alias("FREIGHT_VALUE"))
    pay = clean["payments"].groupBy("order_id").agg(F.sum("payment_value").alias("PAYMENT_VALUE"))
    rev = clean["reviews"].groupBy("order_id").agg(F.avg("review_score").alias("REVIEW_SCORE"))
    o = o.join(it, "order_id", "left").join(pay, "order_id", "left").join(rev, "order_id", "left")
    delivered = F.col("evaluable_delivery")
    out = o.select(
        skey("order_id").alias("SHIPMENT_KEY"), F.col("order_id").alias("ORDER_ID"), "CUSTOMER_KEY",
        F.when(F.col("_zip").isNull(), F.lit(M.UNKNOWN_KEY)).otherwise(skey("_zip")).alias("CUSTOMER_GEOGRAPHY_KEY"),
        skey("order_status").alias("ORDER_STATUS_KEY"),
        date_key("order_purchase_timestamp").alias("PURCHASE_DATE_KEY"), date_key("order_approved_at").alias("APPROVED_DATE_KEY"),
        date_key("order_delivered_carrier_date").alias("CARRIER_DATE_KEY"),
        date_key("order_delivered_customer_date").alias("DELIVERED_DATE_KEY"),
        date_key("order_estimated_delivery_date").alias("ESTIMATED_DATE_KEY"),
        F.col("order_purchase_timestamp").alias("PURCHASE_TS"),
        F.coalesce("ITEM_COUNT", F.lit(0)).alias("ITEM_COUNT"),
        F.coalesce("ITEMS_VALUE", F.lit(0.0)).alias("ITEMS_VALUE"), F.coalesce("FREIGHT_VALUE", F.lit(0.0)).alias("FREIGHT_VALUE"),
        (F.coalesce("ITEMS_VALUE", F.lit(0.0)) + F.coalesce("FREIGHT_VALUE", F.lit(0.0))).alias("ORDER_TOTAL"),
        F.coalesce("PAYMENT_VALUE", F.lit(0.0)).alias("PAYMENT_VALUE"), "REVIEW_SCORE",
        ((F.unix_timestamp("order_approved_at") - F.unix_timestamp("order_purchase_timestamp")) / 3600.0).alias("APPROVAL_HOURS"),
        C.day_diff(F.col("order_delivered_carrier_date"), F.col("order_purchase_timestamp")).alias("HANDLING_DAYS"),
        C.day_diff(F.col("order_delivered_customer_date"), F.col("order_delivered_carrier_date")).alias("TRANSIT_DAYS"),
        F.when(delivered, C.day_diff(F.col("order_delivered_customer_date"), F.col("order_purchase_timestamp"))).alias("DELIVERY_DAYS"),
        C.day_diff(F.col("order_estimated_delivery_date"), F.col("order_purchase_timestamp")).alias("ESTIMATED_DAYS"),
        F.col("delay_days").alias("DELAY_DAYS"),
        F.when(delivered, 1).otherwise(0).alias("IS_DELIVERED"), F.coalesce(F.col("is_late"), F.lit(0)).alias("IS_LATE"))
    return conform(out, "FACT_SHIPMENTS", batch_id)


def fact_order_items(clean, shipments: DataFrame, batch_id) -> DataFrame:
    # NB: Spark column resolution is case-insensitive, so the shipment's ORDER_ID must be aliased before the join
    s = shipments.select(F.col("ORDER_ID").alias("_oid"), "SHIPMENT_KEY", "CUSTOMER_KEY", "CUSTOMER_GEOGRAPHY_KEY", "ORDER_STATUS_KEY",
                         "PURCHASE_DATE_KEY", "DELIVERED_DATE_KEY", "ESTIMATED_DATE_KEY", "PURCHASE_TS", "IS_DELIVERED",
                         "IS_LATE", "DELIVERY_DAYS", "DELAY_DAYS")
    it = clean["items"].join(s, clean["items"]["order_id"] == s["_oid"], "inner").drop("_oid")
    it = _member_key(it, "product_id", clean["products"], "product_id", "PRODUCT_KEY")
    it = _member_key(it, "seller_id", clean["sellers"], "seller_id", "SELLER_KEY")
    sel = clean["sellers"].select(F.col("seller_id").alias("_sid"), F.col("seller_zip_code_prefix").alias("_szip"))
    it = it.join(F.broadcast(sel), it["seller_id"] == sel["_sid"], "left")
    out = it.select(
        skey("order_id", "order_item_id").alias("ORDER_ITEM_KEY"), F.col("order_id").alias("ORDER_ID"),
        F.col("order_item_id").alias("ORDER_ITEM_ID"), "SHIPMENT_KEY", "CUSTOMER_KEY", "PRODUCT_KEY", "SELLER_KEY",
        F.when(F.col("_szip").isNull(), F.lit(M.UNKNOWN_KEY)).otherwise(skey("_szip")).alias("SELLER_GEOGRAPHY_KEY"),
        "CUSTOMER_GEOGRAPHY_KEY", "ORDER_STATUS_KEY", "PURCHASE_DATE_KEY",
        date_key("shipping_limit_date").alias("SHIPPING_LIMIT_DATE_KEY"), "DELIVERED_DATE_KEY", "ESTIMATED_DATE_KEY",
        "PURCHASE_TS", F.col("price").alias("PRICE"), F.col("freight_value").alias("FREIGHT_VALUE"),
        (F.col("price") + F.col("freight_value")).alias("ITEM_TOTAL"), "IS_DELIVERED", "IS_LATE", "DELIVERY_DAYS", "DELAY_DAYS")
    return conform(out, "FACT_ORDER_ITEMS", batch_id)


def fact_payments(clean, shipments, batch_id):
    s = shipments.select(F.col("ORDER_ID").alias("_oid"), "SHIPMENT_KEY", "CUSTOMER_KEY", "PURCHASE_DATE_KEY", "PURCHASE_TS")
    p = clean["payments"].join(s, clean["payments"]["order_id"] == s["_oid"], "inner").drop("_oid")
    out = p.select(
        skey("order_id", "payment_sequential").alias("PAYMENT_KEY"), F.col("order_id").alias("ORDER_ID"),
        F.col("payment_sequential").alias("PAYMENT_SEQUENTIAL"), "SHIPMENT_KEY", "CUSTOMER_KEY",
        skey("payment_type").alias("PAYMENT_TYPE_KEY"), "PURCHASE_DATE_KEY", "PURCHASE_TS",
        F.col("payment_installments").alias("INSTALLMENTS"), F.col("payment_value").alias("PAYMENT_VALUE"))
    return conform(out, "FACT_PAYMENTS", batch_id)


def fact_reviews(clean, shipments, batch_id):
    s = shipments.select(F.col("ORDER_ID").alias("_oid"), "SHIPMENT_KEY", "CUSTOMER_KEY", "PURCHASE_TS")
    r = clean["reviews"].join(s, clean["reviews"]["order_id"] == s["_oid"], "inner").drop("_oid")
    out = r.select(
        skey("review_id", "order_id").alias("REVIEW_KEY"), F.col("review_id").alias("REVIEW_ID"),
        F.col("order_id").alias("ORDER_ID"), "SHIPMENT_KEY", "CUSTOMER_KEY",
        date_key("review_creation_date").alias("CREATION_DATE_KEY"), date_key("review_answer_timestamp").alias("ANSWER_DATE_KEY"),
        "PURCHASE_TS", F.col("review_score").alias("REVIEW_SCORE"),
        F.when(F.col("review_comment_message").isNotNull(), 1).otherwise(0).alias("HAS_COMMENT"),
        F.length("review_comment_message").alias("COMMENT_LENGTH"),
        ((F.unix_timestamp("review_answer_timestamp") - F.unix_timestamp("review_creation_date")) / 3600.0).alias("ANSWER_HOURS"))
    return conform(out, "FACT_REVIEWS", batch_id)


def restrict_orders(clean: Dict[str, DataFrame], since) -> Dict[str, DataFrame]:
    """Incremental slice: only orders purchased on/after `since` (+ their items, payments, reviews)."""
    if since is None:
        return clean
    o = clean["orders"].filter(F.col("order_purchase_timestamp") >= F.lit(since).cast("timestamp"))
    out = dict(clean)
    out["orders"] = o
    for k in ("items", "payments", "reviews"):
        out[k] = clean[k].join(o.select("order_id"), "order_id", "left_semi")
    return out


def build_all(spark, clean: Dict[str, DataFrame], batch_id: str, since=None) -> Dict[str, DataFrame]:
    """Dimensions are always full (small, MERGE-idempotent); facts honour the incremental slice."""
    sl = restrict_orders(clean, since)
    ship = fact_shipments(sl, batch_id)
    return {
        "DIM_DATE": dim_date(spark, [(clean["orders"], ["order_purchase_timestamp", "order_approved_at",
                                                        "order_delivered_carrier_date", "order_delivered_customer_date",
                                                        "order_estimated_delivery_date"]),
                                     (clean["items"], ["shipping_limit_date"]),
                                     (clean["reviews"], ["review_creation_date", "review_answer_timestamp"])], batch_id),
        "DIM_GEOGRAPHY": dim_geography(spark, clean, batch_id),
        "DIM_CUSTOMER": dim_customer(spark, clean, batch_id),
        "DIM_SELLER": dim_seller(spark, clean, batch_id),
        "DIM_PRODUCT": dim_product(spark, clean, batch_id),
        "DIM_PAYMENT_TYPE": dim_payment_type(spark, clean, batch_id),
        "DIM_ORDER_STATUS": dim_order_status(spark, clean, batch_id),
        "FACT_SHIPMENTS": ship,
        "FACT_ORDER_ITEMS": fact_order_items(sl, ship, batch_id),
        "FACT_PAYMENTS": fact_payments(sl, ship, batch_id),
        "FACT_REVIEWS": fact_reviews(sl, ship, batch_id),
    }
