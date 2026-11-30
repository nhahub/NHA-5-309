"""Warehouse validation: schema, keys, referential integrity, reconciliation and business sanity checks.

Runs on the staged tables of one batch (Parquet) so problems are caught BEFORE anything reaches Snowflake.
Every check returns (name, status, detail) with status PASS | FAIL | WARN.  FAIL => the batch must not be loaded.
"""
from __future__ import annotations

import json
import os
import sys
from typing import Dict, List, Tuple

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from src.sc import dwh_model as M  # noqa: E402

Check = Tuple[str, str, str]


def _sum(df: DataFrame, col: str) -> float:
    """Sum as a float (DECIMAL columns come back as decimal.Decimal, which cannot mix with float)."""
    v = df.agg(F.sum(col)).first()[0]
    return round(float(v), 2) if v is not None else 0.0


def _chk(name: str, bad: int, detail_ok: str = "0 violations", warn: bool = False) -> Check:
    return (name, "PASS" if bad == 0 else ("WARN" if warn else "FAIL"), detail_ok if bad == 0 else f"{bad:,} violations")


def validate(tables: Dict[str, DataFrame], counts: Dict[str, int], full_load: bool = True) -> List[Check]:
    """`counts`: reconciliation inputs produced by the build (source rows, rejected rows, kept rows per dataset)."""
    out: List[Check] = []

    # 1. schema == registry (names, order, types)
    for name, df in tables.items():
        want = [(c, t) for c, t in M.spark_schema_cols(name)]
        got = [(f.name, f.dataType.simpleString()) for f in df.schema.fields]
        out.append((f"schema {name}", "PASS" if want == got else "FAIL", "matches registry" if want == got else f"{got} != {want}"))

    # 2. primary keys: not null + unique (also detects surrogate-key hash collisions)
    for name, df in tables.items():
        pk = list(M.TABLES[name].pk)
        nulls = df.filter(" OR ".join(f"{c} IS NULL" for c in pk)).count()
        dups = df.groupBy(*pk).count().filter("count > 1").count()
        out.append(_chk(f"PK not null {name}", nulls))
        out.append(_chk(f"PK unique {name}", dups))

    # 3. foreign keys: never NULL, always resolvable (facts -> dims, facts -> shipments, dim -> geography)
    for name, df in tables.items():
        for col, parent, pcol in M.TABLES[name].fks:
            if parent not in tables:
                continue
            nulls = df.filter(F.col(col).isNull()).count()
            orphans = (df.select(col).distinct().join(tables[parent].select(F.col(pcol).alias(col)), col, "left_anti")
                       .filter(F.col(col).isNotNull()).count())
            out.append(_chk(f"FK {name}.{col} -> {parent}.{pcol}", nulls + orphans))

    # 4. reconciliation source -> staging
    sh, it, pa, rv = (tables[t] for t in M.FACT_ORDER)
    n = lambda df: df.count()  # noqa: E731
    for src, tbl in (("orders", sh), ("items", it), ("payments", pa), ("reviews", rv)):
        exp = counts[f"{src}_kept"]
        out.append((f"reconcile rows {src}: kept == fact", "PASS" if n(tbl) == exp else "FAIL", f"fact={n(tbl):,} kept={exp:,}"))
        if full_load:    # an incremental slice reads/rejects a different population than the facts contain
            tot, rej = counts[f"{src}_read"], counts[f"{src}_rejected"]
            out.append((f"reconcile rows {src}: read == kept + rejected", "PASS" if tot == exp + rej else "FAIL",
                        f"read={tot:,} kept={exp:,} rejected={rej:,}"))
    for key, df, col in (("items_price", it, "PRICE"), ("items_freight", it, "FREIGHT_VALUE"),
                         ("payments_value", pa, "PAYMENT_VALUE")):
        got = _sum(df, col)
        exp = round(counts[f"sum_{key}"], 2)
        out.append((f"reconcile sum {key}", "PASS" if abs(got - exp) < 0.01 else "FAIL", f"fact={got:,.2f} clean={exp:,.2f}"))

    # 5. internal consistency between facts
    a, b = _sum(sh, "ITEMS_VALUE"), _sum(it, "PRICE")
    out.append(("shipments.ITEMS_VALUE == order_items.PRICE", "PASS" if abs(a - b) < 0.01 else "FAIL", f"{a:,.2f} vs {b:,.2f}"))
    a = int(sh.agg(F.sum("ITEM_COUNT")).first()[0] or 0)
    out.append(("shipments.ITEM_COUNT == #order_items", "PASS" if a == n(it) else "FAIL", f"{a:,} vs {n(it):,}"))
    out.append(_chk("order_items.ITEM_TOTAL = PRICE + FREIGHT",
                    it.filter(F.abs(F.col("ITEM_TOTAL") - F.col("PRICE") - F.col("FREIGHT_VALUE")) > 0.005).count()))

    # 6. business sanity
    out.append(_chk("IS_LATE implies IS_DELIVERED", sh.filter("IS_LATE = 1 AND IS_DELIVERED = 0").count()))
    out.append(_chk("DELIVERY_DAYS >= 0", sh.filter("DELIVERY_DAYS < 0").count(), warn=True))
    out.append(_chk("review score within 1..5", rv.filter("REVIEW_SCORE NOT BETWEEN 1 AND 5").count()))
    out.append(_chk("price > 0", it.filter("PRICE <= 0").count()))
    out.append(_chk("delivered date not before purchase date",
                    sh.filter("DELIVERED_DATE_KEY <> -1 AND DELIVERED_DATE_KEY < PURCHASE_DATE_KEY").count(), warn=True))
    return out


def summarize(checks: List[Check]) -> Dict[str, int]:
    r = {"PASS": 0, "WARN": 0, "FAIL": 0}
    for _, s, _ in checks:
        r[s] += 1
    return r


def write_report(checks: List[Check], path_prefix: str, meta: dict) -> None:
    os.makedirs(os.path.dirname(path_prefix) or ".", exist_ok=True)
    s = summarize(checks)
    with open(path_prefix + ".json", "w", encoding="utf-8") as fh:
        json.dump({"meta": meta, "summary": s, "checks": [{"check": c, "status": st, "detail": d} for c, st, d in checks]},
                  fh, indent=2, default=str)
    lines = [f"# DWH validation - batch {meta.get('batch_id')}", "", f"Result: **{s['PASS']} PASS / {s['WARN']} WARN / {s['FAIL']} FAIL**", "",
             "| Status | Check | Detail |", "|---|---|---|"]
    lines += [f"| {st} | {c} | {d} |" for c, st, d in checks]
    with open(path_prefix + ".md", "w", encoding="utf-8") as fh:
        fh.write("\n".join(lines) + "\n")
