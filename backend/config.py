"""Central configuration for QuickCart Quick-Commerce Platform."""
from __future__ import annotations

import os
from pathlib import Path

ROOT_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = ROOT_DIR / "data"
REFERENCE_DIR = DATA_DIR / "reference"
LAKEHOUSE_DIR = DATA_DIR / "lakehouse"
BRONZE_DIR = LAKEHOUSE_DIR / "bronze"
SILVER_DIR = LAKEHOUSE_DIR / "silver"
GOLD_DIR = LAKEHOUSE_DIR / "gold"
MODELS_DIR = DATA_DIR / "models"

for _d in (REFERENCE_DIR, BRONZE_DIR, SILVER_DIR, GOLD_DIR, MODELS_DIR):
    _d.mkdir(parents=True, exist_ok=True)

BROKER_MODE = os.getenv("QUICKCART_BROKER", "auto")  # auto | kafka | memory
STATE_MODE = os.getenv("QUICKCART_STATE", "auto")    # auto | redis | memory

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_PARTITIONS = int(os.getenv("KAFKA_PARTITIONS", "3"))
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")

TOPICS = {
    "orders": "order_event",
    "inventory": "inventory_event",
    "riders": "rider_location",
}

SLA_MINUTES = 10.0
LOW_STOCK_THRESHOLD = 10
RESTOCK_TARGET_HOURS = 4
WINDOW_MINUTES = 5
H3_RESOLUTION = 8
