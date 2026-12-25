"""Live Python + Faker Simulator for QuickCart (order_event, inventory_event, rider_location).

Supports normal Navi Mumbai operations and the "7 PM Rain Rush" live demo scenario.
"""
from __future__ import annotations

import random
import threading
import time
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

import pandas as pd
from faker import Faker

from backend.config import H3_RESOLUTION, REFERENCE_DIR, TOPICS
from backend.h3_utils import latlng_to_h3
from backend.streaming.broker import PartitionedBroker

fake = Faker("en_IN")

RAIN_RUSH_HERO_SKUS = [
    "SKU-0001",  # Tata Tea Assam Gold Tea
    "SKU-0002",  # Brooke Bond Masala Chai Blend
    "SKU-0003",  # Wagh Bakri Ginger Elaichi Chai
    "SKU-0161",  # Haldiram Classic Salted Chips
    "SKU-0162",  # Balaji Aloo Bhujia
    "SKU-0170",  # Britannia Marie Gold Biscuits
    "SKU-0401",  # Modern Whole Wheat Bread
    "SKU-0404",  # Britannia Mumbai Ladi Pav
    "SKU-0406",  # English Oven Garlic Herb Bread
]


class LiveSimulator:
    """Continuously emits order_event, inventory_event, and rider_location streams."""

    def __init__(self, broker: PartitionedBroker, order_service: Any, state_store: Any) -> None:
        self.broker = broker
        self.order_service = order_service
        self.state = state_store
        self.rng = random.Random(2026)

        self.stores_df = pd.read_parquet(REFERENCE_DIR / "dark_stores.parquet")
        self.catalogue_df = pd.read_parquet(REFERENCE_DIR / "product_catalogue.parquet")
        self.stores = self.stores_df.to_dict("records")
        self.store_map = {s["store_id"]: s for s in self.stores}
        self.sku_records = self.catalogue_df.head(220).to_dict("records")

        self.rain_rush_active: bool = False
        self.weather: str = "clear"
        self.sim_hour: int = 18
        self.running: bool = False
        self._thread: Optional[threading.Thread] = None
        self._tick_count: int = 0
        self._drain_stores = ["DS-01", "DS-02"]

    def start(self) -> None:
        if self.running:
            return
        self.running = True
        self._thread = threading.Thread(target=self._run_loop, daemon=True, name="quickcart-simulator")
        self._thread.start()

    def stop(self) -> None:
        self.running = False

    def trigger_rain_rush(self) -> Dict[str, Any]:
        self.rain_rush_active = True
        self.weather = "heavy_rain"
        self.sim_hour = 19

        drained_events = 0
        for sid in self._drain_stores:
            for sku in RAIN_RUSH_HERO_SKUS:
                curr = self.state.hget_int(f"inv:{sid}", sku, 0)
                if curr > 2:
                    target = 0 if sku in ("SKU-0001", "SKU-0161", "SKU-0401", "SKU-0002") else 3
                    delta = target - curr
                    self.emit_inventory_event(sid, sku, delta, reason="sale")
                    drained_events += 1

        self.order_service.seed_sla_risk_orders()

        return {
            "scenario": "7_pm_rain_rush",
            "weather": self.weather,
            "sim_hour": self.sim_hour,
            "drained_stores": self._drain_stores,
            "drained_sku_events": drained_events,
        }

    def reset_normal(self) -> Dict[str, Any]:
        self.rain_rush_active = False
        self.weather = "clear"
        self.sim_hour = 18
        self.order_service.replenish_all_stores()
        return {"scenario": "normal", "weather": self.weather, "sim_hour": self.sim_hour}

    def emit_inventory_event(self, store_id: str, sku: str, qty_change: int, reason: str) -> Dict[str, Any]:
        evt = {
            "event_id": f"INV-{uuid.uuid4().hex[:10].upper()}",
            "store_id": store_id,
            "sku": sku,
            "qty_change": int(qty_change),
            "reason": reason,
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        self.broker.publish(TOPICS["inventory"], key=store_id, value=evt)
        return evt

    def emit_rider_ping(self, rider: Dict[str, Any]) -> Dict[str, Any]:
        evt = {
            "rider_id": rider["rider_id"],
            "rider_name": rider["rider_name"],
            "store_id": rider["store_id"],
            "lat": round(rider["lat"], 6),
            "lon": round(rider["lon"], 6),
            "h3_index": latlng_to_h3(rider["lat"], rider["lon"], H3_RESOLUTION),
            "status": rider["status"],
            "current_order_id": rider.get("current_order_id"),
            "speed_kmh": rider.get("speed_kmh", 24.0),
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        self.broker.publish(TOPICS["riders"], key=rider["store_id"], value=evt)
        return evt

    def _simulate_customer_order(self) -> None:
        if self.rain_rush_active and self.rng.random() < 0.45:
            home_store = self.store_map[self.rng.choice(self._drain_stores)]
        else:
            home_store = self.rng.choice(self.stores)

        cust_lat = home_store["lat"] + self.rng.uniform(-0.014, 0.014)
        cust_lon = home_store["lon"] + self.rng.uniform(-0.014, 0.014)

        items: List[Dict[str, Any]] = []
        if self.rain_rush_active and self.rng.random() < 0.72:
            chosen_skus = self.rng.sample(RAIN_RUSH_HERO_SKUS, k=self.rng.randint(2, 4))
            for sku in chosen_skus:
                items.append({"sku": sku, "qty": self.rng.randint(1, 2)})
        else:
            chosen = self.rng.sample(self.sku_records[:80], k=self.rng.randint(2, 4))
            for rec in chosen:
                items.append({"sku": rec["sku"], "qty": self.rng.randint(1, 2)})

        customer_id = f"CUST-{self.rng.randint(1, 5000):05d}"
        customer_name = fake.name()
        self.order_service.place_order(
            customer_id=customer_id,
            customer_name=customer_name,
            lat=cust_lat,
            lon=cust_lon,
            items=items,
            weather=self.weather,
            sim_hour=self.sim_hour,
            source="simulator",
        )

    def _simulate_background_inventory(self) -> None:
        store = self.rng.choice(self.stores)
        sku = self.rng.choice(self.sku_records[:80])["sku"]
        roll = self.rng.random()
        if roll < 0.18:
            reason = "damage" if self.rng.random() < 0.6 else "return"
            delta = -1 if reason == "damage" else 1
            self.emit_inventory_event(store["store_id"], sku, delta, reason=reason)
        elif roll < 0.35 and not (self.rain_rush_active and store["store_id"] in self._drain_stores):
            curr = self.state.hget_int(f"inv:{store['store_id']}", sku, 20)
            if curr < 18:
                self.emit_inventory_event(store["store_id"], sku, 25, reason="restock")

    def _advance_riders_and_deliveries(self) -> None:
        riders = self.order_service.advance_riders_tick(weather=self.weather)
        sample_size = min(len(riders), 25)
        for rider in self.rng.sample(riders, k=sample_size):
            self.emit_rider_ping(rider)

    def _run_loop(self) -> None:
        while self.running:
            try:
                self._tick_count += 1
                orders_per_tick = 2 if self.rain_rush_active else 1
                for _ in range(orders_per_tick):
                    self._simulate_customer_order()

                if self._tick_count % 2 == 0:
                    self._simulate_background_inventory()

                self._advance_riders_and_deliveries()
            except Exception:
                pass
            time.sleep(1.3 if self.rain_rush_active else 2.2)
