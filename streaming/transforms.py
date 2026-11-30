"""Pure Spark DataFrame transformations for the streaming pipeline (testable without Kafka).

Every function takes / returns DataFrames; none of them knows whether the source is Kafka or files.

Stages per entity
-----------------
parse_<entity>(raw)  raw(value STRING, topic STRING, kafka_ts TIMESTAMP)
    -> typed columns + event_time + is_valid + reject_reason
    * explicit schema (`envelope_schema`), `from_json` => malformed JSON yields NULL struct
    * every field is cast with try_cast / try_to_timestamp: bad values become NULL, never an exception
    * validation rules produce a *reason string* so quarantined rows are explainable
"""
from __future__ import annotations

from typing import List

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from src.sc.entities import ENTITIES

ORDER_STATUSES = ["delivered", "shipped", "canceled", "unavailable", "invoiced", "processing", "created", "approved"]
PAYMENT_TYPES = ["credit_card", "boleto", "voucher", "debit_card", "not_defined"]
TS_FMT = "yyyy-MM-dd HH:mm:ss"


def envelope_schema(entity: str) -> StructType:
    """Explicit schema of the JSON envelope; payload fields are strings exactly as in the CSV."""
    payload = StructType([StructField(c, StringType(), True) for c in ENTITIES[entity].columns])
    return StructType([
        StructField("event_id", StringType()), StructField("entity", StringType()),
        StructField("source_file", StringType()), StructField("row_number", IntegerType()),
        StructField("produced_at", StringType()), StructField("schema_version", IntegerType()),
        StructField("payload", payload),
    ])


def _ts(col: str):
    return F.coalesce(F.try_to_timestamp(F.col(col), F.lit(TS_FMT)), F.try_to_timestamp(F.col(col), F.lit("yyyy-MM-dd")))


def _reason(*checks) -> "F.Column":
    """First failing check's reason (checks = [(condition_that_is_BAD, 'reason'), ...]) else NULL."""
    expr = F.lit(None).cast("string")
    for bad, why in reversed(checks):
        expr = F.when(bad, F.lit(why)).otherwise(expr)
    return expr


def _base(raw: DataFrame, entity: str) -> DataFrame:
    """Parse the envelope and add event_time (stream/replay clock) and the common checks."""
    ent = ENTITIES[entity]
    parsed = raw.select("value", "topic", "kafka_ts", F.from_json("value", envelope_schema(entity)).alias("e"))
    df = parsed.select(
        "value", "topic", "kafka_ts",
        F.col("e.event_id").alias("event_id"), F.col("e.entity").alias("env_entity"),
        F.col("e.produced_at").alias("produced_at"), F.col("e.schema_version").alias("schema_version"),
        F.col("e").isNull().alias("_no_envelope"),
        *[F.col(f"e.payload.{c}").alias(c) for c in ent.columns],
    )
    # event time = producer replay clock; fall back to Kafka timestamp, then processing time
    return df.withColumn("event_time", F.coalesce(F.try_to_timestamp(F.col("produced_at"),
                                                                      F.lit("yyyy-MM-dd'T'HH:mm:ss.SSSX")),
                                                  F.col("kafka_ts"), F.current_timestamp()))


def _required(ent_name: str):
    ent = ENTITIES[ent_name]
    miss = [F.col(c).isNull() | (F.trim(F.col(c)) == "") for c in ent.required]
    any_missing = miss[0]
    for m in miss[1:]:
        any_missing = any_missing | m
    return any_missing


def parse_orders(raw: DataFrame) -> DataFrame:
    df = _base(raw, "orders")
    for c in ["order_purchase_timestamp", "order_approved_at", "order_delivered_carrier_date",
              "order_delivered_customer_date", "order_estimated_delivery_date"]:
        df = df.withColumn(f"{c}_ts", _ts(c))
    df = df.withColumn("reject_reason", _reason(
        (F.col("_no_envelope") | F.col("event_id").isNull(), "malformed_json_or_envelope"),
        (F.col("env_entity") != "orders", "entity_mismatch"),
        (_required("orders"), "missing_required_field"),
        (~F.col("order_status").isin(ORDER_STATUSES), "invalid_order_status"),
        (F.col("order_purchase_timestamp_ts").isNull(), "unparseable_purchase_timestamp"),
        (F.col("order_delivered_customer_date").isNotNull() & F.col("order_delivered_customer_date_ts").isNull(),
         "unparseable_delivery_timestamp"),
    ))
    delivered = (F.col("order_status") == "delivered") & F.col("order_delivered_customer_date_ts").isNotNull()
    est = F.col("order_estimated_delivery_date_ts")
    return (df.withColumn("is_valid", F.col("reject_reason").isNull())
              .withColumn("is_delivered", F.when(delivered, 1).otherwise(0))
              .withColumn("delivery_days", F.when(delivered, F.datediff(F.col("order_delivered_customer_date_ts"),
                                                                       F.col("order_purchase_timestamp_ts"))))
              .withColumn("is_late", F.when(delivered & est.isNotNull(),
                                            F.when(F.to_date("order_delivered_customer_date_ts") > F.to_date(est), 1)
                                            .otherwise(0)).otherwise(0))
              .withColumn("delay_days", F.when(delivered & est.isNotNull(),
                                               F.datediff(F.col("order_delivered_customer_date_ts"), est))))


def parse_order_items(raw: DataFrame) -> DataFrame:
    df = _base(raw, "order_items")
    df = (df.withColumn("price_d", F.col("price").try_cast("double"))
            .withColumn("freight_d", F.col("freight_value").try_cast("double"))
            .withColumn("item_no", F.col("order_item_id").try_cast("int")))
    df = df.withColumn("reject_reason", _reason(
        (F.col("_no_envelope") | F.col("event_id").isNull(), "malformed_json_or_envelope"),
        (F.col("env_entity") != "order_items", "entity_mismatch"),
        (_required("order_items"), "missing_required_field"),
        (F.col("price_d").isNull() | (F.col("price_d") <= 0), "invalid_price"),
        (F.col("freight_d").isNull() & F.col("freight_value").isNotNull() | (F.col("freight_d") < 0), "invalid_freight"),
        (F.col("item_no").isNull() | (F.col("item_no") < 1), "invalid_item_no"),
    ))
    return df.withColumn("is_valid", F.col("reject_reason").isNull())


def parse_order_payments(raw: DataFrame) -> DataFrame:
    df = _base(raw, "order_payments")
    df = (df.withColumn("value_d", F.col("payment_value").try_cast("double"))
            .withColumn("installments_i", F.col("payment_installments").try_cast("int"))
            .withColumn("sequential_i", F.col("payment_sequential").try_cast("int")))
    df = df.withColumn("reject_reason", _reason(
        (F.col("_no_envelope") | F.col("event_id").isNull(), "malformed_json_or_envelope"),
        (F.col("env_entity") != "order_payments", "entity_mismatch"),
        (_required("order_payments"), "missing_required_field"),
        (F.col("value_d").isNull() | (F.col("value_d") < 0), "invalid_payment_value"),
        (~F.col("payment_type").isin(PAYMENT_TYPES), "invalid_payment_type"),
        (F.col("sequential_i").isNull() | (F.col("sequential_i") < 1), "invalid_payment_sequential"),
    ))
    return df.withColumn("is_valid", F.col("reject_reason").isNull())


def parse_order_reviews(raw: DataFrame) -> DataFrame:
    df = _base(raw, "order_reviews")
    df = df.withColumn("score_i", F.col("review_score").try_cast("int"))
    df = df.withColumn("reject_reason", _reason(
        (F.col("_no_envelope") | F.col("event_id").isNull(), "malformed_json_or_envelope"),
        (F.col("env_entity") != "order_reviews", "entity_mismatch"),
        (_required("order_reviews"), "missing_required_field"),
        (F.col("score_i").isNull() | (F.col("score_i") < 1) | (F.col("score_i") > 5), "invalid_review_score"),
    ))
    return df.withColumn("is_valid", F.col("reject_reason").isNull())


PARSERS = {"orders": parse_orders, "order_items": parse_order_items,
           "order_payments": parse_order_payments, "order_reviews": parse_order_reviews}


def for_topic(raw: DataFrame, entity: str) -> DataFrame:
    return raw.filter(F.col("topic") == ENTITIES[entity].topic)


# ----------------------------------------------------------------------------- static enrichment
def load_static(spark, base_dir: str) -> dict:
    """Small reference tables used for stream-static joins (broadcast)."""
    def rd(name, cols):
        ent = ENTITIES[name]
        df = spark.read.option("header", True).option("quote", '"').option("escape", '"').csv(f"{base_dir}/{ent.csv_file}")
        return df.select(*cols).dropDuplicates([cols[0]])
    prod = rd("products", ["product_id", "product_category_name"])
    tr = rd("product_category_translation", ["product_category_name", "product_category_name_english"])
    products = (prod.join(F.broadcast(tr), "product_category_name", "left")
                .select("product_id", F.coalesce("product_category_name_english", "product_category_name",
                                                  F.lit("unknown")).alias("category")))
    return {
        "customers": F.broadcast(rd("customers", ["customer_id", "customer_state"])),
        "sellers": F.broadcast(rd("sellers", ["seller_id", "seller_state"])),
        "products": F.broadcast(products),
    }


# ----------------------------------------------------------------------------- aggregations
def _dedup(valid: DataFrame, delay: str) -> DataFrame:
    """Watermark + de-duplication on event_id (at-least-once Kafka delivery => duplicates possible)."""
    return valid.withWatermark("event_time", delay).dropDuplicatesWithinWatermark(["event_id"])


def orders_kpi(parsed: DataFrame, static: dict, window: str, delay: str) -> DataFrame:
    v = _dedup(parsed.filter("is_valid"), delay).join(static["customers"], "customer_id", "left")
    return (v.withColumn("customer_state", F.coalesce("customer_state", F.lit("??")))
             .groupBy(F.window("event_time", window).alias("w"), "order_status", "customer_state")
             .agg(F.count("*").alias("orders"),
                  F.sum("is_delivered").alias("delivered_orders"),
                  F.sum("is_late").alias("late_orders"),
                  F.sum(F.coalesce("delivery_days", F.lit(0))).alias("sum_delivery_days"),
                  F.count("delivery_days").alias("n_delivery_days"))
             .select(F.col("w.start").alias("window_start"), "order_status", "customer_state", "orders",
                     "delivered_orders", "late_orders", "sum_delivery_days", "n_delivery_days"))


def items_kpi(parsed: DataFrame, static: dict, window: str, delay: str) -> DataFrame:
    v = (_dedup(parsed.filter("is_valid"), delay)
         .join(static["sellers"], "seller_id", "left").join(static["products"], "product_id", "left"))
    return (v.withColumn("seller_state", F.coalesce("seller_state", F.lit("??")))
             .withColumn("category", F.coalesce("category", F.lit("unknown")))
             .groupBy(F.window("event_time", window).alias("w"), "seller_state", "category")
             .agg(F.count("*").alias("items"), F.sum("price_d").alias("revenue"),
                  F.sum(F.coalesce("freight_d", F.lit(0.0))).alias("freight"))
             .select(F.col("w.start").alias("window_start"), "seller_state", "category", "items", "revenue", "freight"))


def sellers_kpi(parsed: DataFrame, static: dict, window: str, delay: str) -> DataFrame:
    v = _dedup(parsed.filter("is_valid"), delay).join(static["sellers"], "seller_id", "left")
    return (v.withColumn("seller_state", F.coalesce("seller_state", F.lit("??")))
             .groupBy(F.window("event_time", window).alias("w"), "seller_id", "seller_state")
             .agg(F.count("*").alias("items"), F.sum("price_d").alias("revenue"))
             .select(F.col("w.start").alias("window_start"), "seller_id", "seller_state", "items", "revenue"))


def payments_kpi(parsed: DataFrame, window: str, delay: str) -> DataFrame:
    v = _dedup(parsed.filter("is_valid"), delay)
    return (v.groupBy(F.window("event_time", window).alias("w"), "payment_type")
             .agg(F.count("*").alias("payments"), F.sum("value_d").alias("payment_value"),
                  F.sum(F.coalesce("installments_i", F.lit(1))).alias("sum_installments"))
             .select(F.col("w.start").alias("window_start"), "payment_type", "payments", "payment_value",
                     "sum_installments"))


def reviews_kpi(parsed: DataFrame, window: str, delay: str) -> DataFrame:
    v = _dedup(parsed.filter("is_valid"), delay)
    return (v.groupBy(F.window("event_time", window).alias("w"), F.col("score_i").alias("review_score"))
             .agg(F.count("*").alias("reviews"))
             .select(F.col("w.start").alias("window_start"), "review_score", "reviews"))


def quality_kpi(parsed_list: List[DataFrame], window: str, delay: str) -> DataFrame:
    """Valid vs rejected messages per topic/reason per window (data-quality KPI)."""
    cols = [p.select("topic", "event_time", "is_valid", F.coalesce("reject_reason", F.lit("ok")).alias("reason"))
            for p in parsed_list]
    u = cols[0]
    for c in cols[1:]:
        u = u.unionByName(c)
    return (u.withWatermark("event_time", delay)
             .groupBy(F.window("event_time", window).alias("w"), "topic", "is_valid", "reason")
             .agg(F.count("*").alias("messages"))
             .select(F.col("w.start").alias("window_start"), "topic",
                     F.col("is_valid").cast("int").alias("is_valid"), "reason", "messages"))
