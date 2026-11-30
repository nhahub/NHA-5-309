"""Dimensional model registry: the single source of truth for the data warehouse.

The same definitions drive
  * the Spark job's output schema      (spark/dwh_build.py  -> `spark_schema_cols`)
  * the Snowflake DDL / MERGE scripts  (scripts/gen_snowflake_sql.py -> snowflake/dwh/*.sql)
  * FK / PK / reconciliation checks    (spark/dwh_validate.py, snowflake/dwh/04_validation.sql)
so the layers cannot drift apart.  tests/test_dwh_model.py fails if the committed SQL is stale.

Conventions
  * surrogate keys: BIGINT = xxhash64(natural key).  Deterministic => identical across batches and
    environments, so incremental loads and MERGE need no key lookups / sequences.  Uniqueness is asserted
    by validation (collision probability for ~10^6 keys is ~10^-7).
  * unknown member: every dimension has a row with key -1 ("Unknown"); facts never carry NULL foreign keys.
  * ROW_HASH (sha256 of the attributes) lets MERGE update only rows that really changed.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

UNKNOWN_KEY = -1


@dataclass(frozen=True)
class Col:
    name: str
    sf_type: str                          # Snowflake type
    fk: Optional[Tuple[str, str]] = None  # (referenced table, referenced column)


@dataclass(frozen=True)
class Table:
    name: str
    kind: str                             # "dim" | "fact"
    grain: str
    pk: Tuple[str, ...]
    columns: Tuple[Col, ...]
    description: str = ""

    @property
    def col_names(self) -> List[str]:
        return [c.name for c in self.columns]

    @property
    def fks(self) -> List[Tuple[str, str, str]]:
        return [(c.name, c.fk[0], c.fk[1]) for c in self.columns if c.fk]


K, I, D2, F, S, TS, DT, B, I1 = ("NUMBER(19,0)", "NUMBER(10,0)", "NUMBER(12,2)", "FLOAT", "VARCHAR",
                                 "TIMESTAMP_NTZ", "DATE", "BOOLEAN", "NUMBER(1,0)")

_AUDIT = (Col("ROW_HASH", "VARCHAR(64)"), Col("BATCH_ID", "VARCHAR(32)"))
_FK_DATE = lambda n: Col(n, I, ("DIM_DATE", "DATE_KEY"))  # noqa: E731


TABLES: Dict[str, Table] = {t.name: t for t in [
    Table("DIM_DATE", "dim", "one row per calendar day (+ unknown member)", ("DATE_KEY",), (
        Col("DATE_KEY", I), Col("FULL_DATE", DT), Col("DAY_OF_MONTH", I), Col("MONTH_NUM", I), Col("MONTH_NAME", S),
        Col("QUARTER_NUM", I), Col("YEAR_NUM", I), Col("YEAR_MONTH", "VARCHAR(7)"), Col("WEEK_OF_YEAR", I),
        Col("DAY_OF_WEEK", I), Col("DAY_NAME", S), Col("IS_WEEKEND", B), *_AUDIT[:0], Col("BATCH_ID", "VARCHAR(32)")),
        "Calendar covering every date in the data; DATE_KEY = yyyymmdd, -1 = unknown/not applicable"),
    Table("DIM_GEOGRAPHY", "dim", "one row per zip-code prefix", ("GEOGRAPHY_KEY",), (
        Col("GEOGRAPHY_KEY", K), Col("ZIP_CODE_PREFIX", "VARCHAR(10)"), Col("CITY", S), Col("STATE", "VARCHAR(8)"),
        Col("LATITUDE", F), Col("LONGITUDE", F), Col("GEO_POINTS", I), *_AUDIT),
        "Zip prefix with average coordinates; shared by customers and sellers (role-playing)"),
    Table("DIM_CUSTOMER", "dim", "one row per Olist customer_id (one per order)", ("CUSTOMER_KEY",), (
        Col("CUSTOMER_KEY", K), Col("CUSTOMER_ID", S), Col("CUSTOMER_UNIQUE_ID", S), Col("ZIP_CODE_PREFIX", "VARCHAR(10)"),
        Col("CITY", S), Col("STATE", "VARCHAR(8)"), Col("GEOGRAPHY_KEY", K, ("DIM_GEOGRAPHY", "GEOGRAPHY_KEY")), *_AUDIT),
        "customer_unique_id identifies the real person across orders"),
    Table("DIM_SELLER", "dim", "one row per seller", ("SELLER_KEY",), (
        Col("SELLER_KEY", K), Col("SELLER_ID", S), Col("ZIP_CODE_PREFIX", "VARCHAR(10)"), Col("CITY", S),
        Col("STATE", "VARCHAR(8)"), Col("GEOGRAPHY_KEY", K, ("DIM_GEOGRAPHY", "GEOGRAPHY_KEY")), *_AUDIT), ""),
    Table("DIM_PRODUCT", "dim", "one row per product", ("PRODUCT_KEY",), (
        Col("PRODUCT_KEY", K), Col("PRODUCT_ID", S), Col("CATEGORY_NAME_PT", S), Col("CATEGORY_NAME_EN", S),
        Col("NAME_LENGTH", I), Col("DESCRIPTION_LENGTH", I), Col("PHOTOS_QTY", I), Col("WEIGHT_G", F),
        Col("LENGTH_CM", F), Col("HEIGHT_CM", F), Col("WIDTH_CM", F), Col("VOLUME_CM3", F), Col("SIZE_CLASS", "VARCHAR(16)"),
        *_AUDIT), "English category falls back to the Portuguese name, then 'unknown'"),
    Table("DIM_PAYMENT_TYPE", "dim", "one row per payment method", ("PAYMENT_TYPE_KEY",), (
        Col("PAYMENT_TYPE_KEY", K), Col("PAYMENT_TYPE", S), Col("PAYMENT_GROUP", S), *_AUDIT), ""),
    Table("DIM_ORDER_STATUS", "dim", "one row per order status", ("ORDER_STATUS_KEY",), (
        Col("ORDER_STATUS_KEY", K), Col("ORDER_STATUS", S), Col("STATUS_STAGE", I), Col("IS_FINAL", B),
        Col("IS_SUCCESSFUL", B), *_AUDIT), "lifecycle position of the order"),

    Table("FACT_SHIPMENTS", "fact", "one row per order (= one shipment / delivery)", ("SHIPMENT_KEY",), (
        Col("SHIPMENT_KEY", K), Col("ORDER_ID", S),
        Col("CUSTOMER_KEY", K, ("DIM_CUSTOMER", "CUSTOMER_KEY")),
        Col("CUSTOMER_GEOGRAPHY_KEY", K, ("DIM_GEOGRAPHY", "GEOGRAPHY_KEY")),
        Col("ORDER_STATUS_KEY", K, ("DIM_ORDER_STATUS", "ORDER_STATUS_KEY")),
        _FK_DATE("PURCHASE_DATE_KEY"), _FK_DATE("APPROVED_DATE_KEY"), _FK_DATE("CARRIER_DATE_KEY"),
        _FK_DATE("DELIVERED_DATE_KEY"), _FK_DATE("ESTIMATED_DATE_KEY"),
        Col("PURCHASE_TS", TS), Col("ITEM_COUNT", I), Col("ITEMS_VALUE", D2), Col("FREIGHT_VALUE", D2),
        Col("ORDER_TOTAL", D2), Col("PAYMENT_VALUE", D2), Col("REVIEW_SCORE", F), Col("APPROVAL_HOURS", F),
        Col("HANDLING_DAYS", I), Col("TRANSIT_DAYS", I), Col("DELIVERY_DAYS", I), Col("ESTIMATED_DAYS", I),
        Col("DELAY_DAYS", I), Col("IS_DELIVERED", I1), Col("IS_LATE", I1), *_AUDIT),
        "Delivery lifecycle + order totals. Orders without items (cancelled/unavailable) are kept with ITEM_COUNT=0."),
    Table("FACT_ORDER_ITEMS", "fact", "one row per order line (order_id, order_item_id)", ("ORDER_ITEM_KEY",), (
        Col("ORDER_ITEM_KEY", K), Col("ORDER_ID", S), Col("ORDER_ITEM_ID", I),
        Col("SHIPMENT_KEY", K, ("FACT_SHIPMENTS", "SHIPMENT_KEY")),
        Col("CUSTOMER_KEY", K, ("DIM_CUSTOMER", "CUSTOMER_KEY")),
        Col("PRODUCT_KEY", K, ("DIM_PRODUCT", "PRODUCT_KEY")),
        Col("SELLER_KEY", K, ("DIM_SELLER", "SELLER_KEY")),
        Col("SELLER_GEOGRAPHY_KEY", K, ("DIM_GEOGRAPHY", "GEOGRAPHY_KEY")),
        Col("CUSTOMER_GEOGRAPHY_KEY", K, ("DIM_GEOGRAPHY", "GEOGRAPHY_KEY")),
        Col("ORDER_STATUS_KEY", K, ("DIM_ORDER_STATUS", "ORDER_STATUS_KEY")),
        _FK_DATE("PURCHASE_DATE_KEY"), _FK_DATE("SHIPPING_LIMIT_DATE_KEY"), _FK_DATE("DELIVERED_DATE_KEY"),
        _FK_DATE("ESTIMATED_DATE_KEY"),
        Col("PURCHASE_TS", TS), Col("PRICE", D2), Col("FREIGHT_VALUE", D2), Col("ITEM_TOTAL", D2),
        Col("IS_DELIVERED", I1), Col("IS_LATE", I1), Col("DELIVERY_DAYS", I), Col("DELAY_DAYS", I), *_AUDIT),
        "Sales line; delivery flags are denormalised from the order so product/seller analysis needs one fact only"),
    Table("FACT_PAYMENTS", "fact", "one row per payment (order_id, payment_sequential)", ("PAYMENT_KEY",), (
        Col("PAYMENT_KEY", K), Col("ORDER_ID", S), Col("PAYMENT_SEQUENTIAL", I),
        Col("SHIPMENT_KEY", K, ("FACT_SHIPMENTS", "SHIPMENT_KEY")),
        Col("CUSTOMER_KEY", K, ("DIM_CUSTOMER", "CUSTOMER_KEY")),
        Col("PAYMENT_TYPE_KEY", K, ("DIM_PAYMENT_TYPE", "PAYMENT_TYPE_KEY")),
        _FK_DATE("PURCHASE_DATE_KEY"), Col("PURCHASE_TS", TS), Col("INSTALLMENTS", I), Col("PAYMENT_VALUE", D2),
        *_AUDIT), ""),
    Table("FACT_REVIEWS", "fact", "one row per (review_id, order_id)", ("REVIEW_KEY",), (
        Col("REVIEW_KEY", K), Col("REVIEW_ID", S), Col("ORDER_ID", S),
        Col("SHIPMENT_KEY", K, ("FACT_SHIPMENTS", "SHIPMENT_KEY")),
        Col("CUSTOMER_KEY", K, ("DIM_CUSTOMER", "CUSTOMER_KEY")),
        _FK_DATE("CREATION_DATE_KEY"), _FK_DATE("ANSWER_DATE_KEY"), Col("PURCHASE_TS", TS),
        Col("REVIEW_SCORE", I), Col("HAS_COMMENT", I1), Col("COMMENT_LENGTH", I), Col("ANSWER_HOURS", F), *_AUDIT),
        "A review_id can cover several orders in the source, hence the composite natural key"),
]}

DIM_ORDER = ["DIM_DATE", "DIM_GEOGRAPHY", "DIM_CUSTOMER", "DIM_SELLER", "DIM_PRODUCT", "DIM_PAYMENT_TYPE",
             "DIM_ORDER_STATUS"]
FACT_ORDER = ["FACT_SHIPMENTS", "FACT_ORDER_ITEMS", "FACT_PAYMENTS", "FACT_REVIEWS"]
LOAD_ORDER = DIM_ORDER + FACT_ORDER          # parents before children
FACT_PURCHASE_TS = {"FACT_SHIPMENTS", "FACT_ORDER_ITEMS", "FACT_PAYMENTS", "FACT_REVIEWS"}

SPARK_TYPES = {"NUMBER(19,0)": "bigint", "NUMBER(10,0)": "int", "NUMBER(12,2)": "decimal(12,2)", "FLOAT": "double",
               "VARCHAR": "string", "TIMESTAMP_NTZ": "timestamp", "DATE": "date", "BOOLEAN": "boolean",
               "NUMBER(1,0)": "int"}


def spark_type(sf_type: str) -> str:
    return "string" if sf_type.startswith("VARCHAR") else SPARK_TYPES[sf_type]


def spark_schema_cols(table: str) -> List[Tuple[str, str]]:
    return [(c.name, spark_type(c.sf_type)) for c in TABLES[table].columns]
