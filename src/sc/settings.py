"""Central, environment-driven configuration. No credentials live in code.

Every value can be overridden with an environment variable (see `.env.example`).
A `.env` file in the working directory is loaded automatically when python-dotenv
is installed, but real environment variables always win.
"""
from __future__ import annotations

import os
from dataclasses import dataclass

try:  # optional convenience for local runs
    from dotenv import load_dotenv

    load_dotenv(override=False)
except ImportError:  # pragma: no cover
    pass


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


@dataclass(frozen=True)
class Settings:
    # Kafka
    kafka_bootstrap: str = _env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    dlq_topic: str = _env("KAFKA_DLQ_TOPIC", "dead_letter")
    consumer_group: str = _env("KAFKA_CONSUMER_GROUP", "supply_chain_archiver")
    # Local landing zone written by the archiving consumer / read by verify_delivery
    landing_dir: str = _env("LANDING_DIR", "landing")
    # Data
    csv_dir: str = _env("OLIST_CSV_DIR", "Data/raw")
    # Streaming
    serving_db: str = _env("SERVING_DB_PATH", "serving/serving.db")


def get_settings() -> Settings:
    return Settings()
