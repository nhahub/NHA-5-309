"""Entity registry: the single source of truth for every Olist dataset.

Used by the CSV->JSON converter, the Kafka producer/consumer, the Spark streaming
schemas and the tests, so field lists are defined exactly once.
"""
from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Optional, Tuple


@dataclass(frozen=True)
class Entity:
    name: str                      # logical name, also used in the JSON envelope
    csv_file: str                  # original Olist file name
    columns: Tuple[str, ...]       # exact CSV header, in order
    key: Tuple[str, ...]           # natural key columns
    required: Tuple[str, ...]      # fields that must be non-empty for a record to be valid
    topic_default: str             # default Kafka topic name
    streamed: bool                 # True = replayed as a real-time stream by default
    order_ref: Optional[str] = None  # column linking to orders (used to order the replay)
    time_col: Optional[str] = None   # own timestamp column (used when there is no order link)

    @property
    def topic(self) -> str:
        """Topic name; override per entity with KAFKA_TOPIC_<NAME>."""
        return os.environ.get(f"KAFKA_TOPIC_{self.name.upper()}", self.topic_default)

    def message_key(self, payload: dict) -> str:
        return "|".join(str(payload.get(k) or "") for k in self.key)


ENTITIES = {e.name: e for e in [
    Entity("orders", "olist_orders_dataset.csv",
           ("order_id", "customer_id", "order_status", "order_purchase_timestamp", "order_approved_at",
            "order_delivered_carrier_date", "order_delivered_customer_date", "order_estimated_delivery_date"),
           ("order_id",), ("order_id", "customer_id", "order_status", "order_purchase_timestamp"),
           "orders", True, order_ref="order_id", time_col="order_purchase_timestamp"),
    Entity("order_items", "olist_order_items_dataset.csv",
           ("order_id", "order_item_id", "product_id", "seller_id", "shipping_limit_date", "price", "freight_value"),
           ("order_id", "order_item_id"), ("order_id", "order_item_id", "product_id", "seller_id", "price"),
           "order_items", True, order_ref="order_id"),
    Entity("order_payments", "olist_order_payments_dataset.csv",
           ("order_id", "payment_sequential", "payment_type", "payment_installments", "payment_value"),
           ("order_id", "payment_sequential"), ("order_id", "payment_sequential", "payment_type", "payment_value"),
           "order_payments", True, order_ref="order_id"),
    Entity("order_reviews", "olist_order_reviews_dataset.csv",
           ("review_id", "order_id", "review_score", "review_comment_title", "review_comment_message",
            "review_creation_date", "review_answer_timestamp"),
           ("review_id", "order_id"), ("review_id", "order_id", "review_score"),
           "order_reviews", True, order_ref="order_id", time_col="review_creation_date"),
    Entity("customers", "olist_customers_dataset.csv",
           ("customer_id", "customer_unique_id", "customer_zip_code_prefix", "customer_city", "customer_state"),
           ("customer_id",), ("customer_id", "customer_unique_id"), "customers", False),
    Entity("sellers", "olist_sellers_dataset.csv",
           ("seller_id", "seller_zip_code_prefix", "seller_city", "seller_state"),
           ("seller_id",), ("seller_id",), "sellers", False),
    Entity("products", "olist_products_dataset.csv",
           ("product_id", "product_category_name", "product_name_lenght", "product_description_lenght",
            "product_photos_qty", "product_weight_g", "product_length_cm", "product_height_cm", "product_width_cm"),
           ("product_id",), ("product_id",), "products", False),
    Entity("geolocation", "olist_geolocation_dataset.csv",
           ("geolocation_zip_code_prefix", "geolocation_lat", "geolocation_lng", "geolocation_city",
            "geolocation_state"),
           ("geolocation_zip_code_prefix", "geolocation_lat", "geolocation_lng"),
           ("geolocation_zip_code_prefix",), "geolocation", False),
    Entity("product_category_translation", "product_category_name_translation.csv",
           ("product_category_name", "product_category_name_english"),
           ("product_category_name",), ("product_category_name",), "product_category_translation", False),
]}

STREAMED = tuple(e for e in ENTITIES.values() if e.streamed)
ENVELOPE_FIELDS = ("event_id", "entity", "source_file", "row_number", "produced_at", "schema_version", "payload")
SCHEMA_VERSION = 1
