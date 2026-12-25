"""Order Service for QuickCart: live stock verification, store routing/rerouting, and rider assignment."""
from __future__ import annotations

import random
import threading
import uuid
from collections import deque
from datetime import datetime, timedelta, timezone
from typing import Any, Deque, Dict, List, Optional, Tuple

import pandas as pd
from faker import Faker

from backend.config import H3_RESOLUTION, REFERENCE_DIR, SLA_MINUTES, TOPICS
from backend.h3_utils import haversine_km, latlng_to_h3
from backend.ml.inference import QuickCartAI
from backend.streaming.broker import PartitionedBroker
from backend.streaming.state_store import StateStore

fake = Faker("en_IN")


class OrderService:
    """Checks live stock, routes to nearest eligible store, assigns nearest free rider."""

    def __init__(self, broker: PartitionedBroker, state: StateStore, ai: QuickCartAI) -> None:
        self.broker = broker
        self.state = state
        self.ai = ai
        self._lock = threading.Lock()
        self.rng = random.Random(77)

        self.stores_df = pd.read_parquet(REFERENCE_DIR / "dark_stores.parquet")
        self.catalogue_df = pd.read_parquet(REFERENCE_DIR / "product_catalogue.parquet")
        self.stores = self.stores_df.to_dict("records")
        self.store_map = {s["store_id"]: s for s in self.stores}
        self.sku_map = self.catalogue_df.set_index("sku").to_dict("index")

        self.riders: Dict[str, Dict[str, Any]] = {}
        self.active_orders: Dict[str, Dict[str, Any]] = {}
        self.recent_orders: Deque[Dict[str, Any]] = deque(maxlen=120)
        self._seed_initial_inventory()
        self._seed_riders()

    def _seed_initial_inventory(self) -> None:
        all_skus = self.catalogue_df[["sku", "popularity_weight", "is_rain_rush_item"]].to_dict("records")
        for store in self.stores:
            sid = store["store_id"]
            init_map: Dict[str, int] = {}
            for item in all_skus:
                if item["is_rain_rush_item"]:
                    init_map[item["sku"]] = self.rng.randint(24, 52)
                elif item["popularity_weight"] >= 2.0:
                    init_map[item["sku"]] = self.rng.randint(22, 48)
                else:
                    init_map[item["sku"]] = self.rng.randint(15, 42)
            self.state.hmset_int(f"inv:{sid}", init_map)

    def replenish_all_stores(self) -> None:
        self._seed_initial_inventory()

    def _seed_riders(self) -> None:
        rider_idx = 1
        for store in self.stores:
            count = int(store["active_riders_target"])
            for _ in range(count):
                rid = f"RDR-{rider_idx:03d}"
                lat = store["lat"] + self.rng.uniform(-0.008, 0.008)
                lon = store["lon"] + self.rng.uniform(-0.008, 0.008)
                self.riders[rid] = {
                    "rider_id": rid,
                    "rider_name": fake.first_name() + " " + fake.last_name(),
                    "store_id": store["store_id"],
                    "home_lat": store["lat"],
                    "home_lon": store["lon"],
                    "lat": round(lat, 6),
                    "lon": round(lon, 6),
                    "status": "free",
                    "current_order_id": None,
                    "target_lat": None,
                    "target_lon": None,
                    "speed_kmh": round(self.rng.uniform(21.0, 29.0), 1),
                    "progress": 0.0,
                }
                rider_idx += 1

    def get_all_inventory_snapshot(self) -> Dict[str, Dict[str, int]]:
        return {s["store_id"]: self.state.hgetall_int(f"inv:{s['store_id']}") for s in self.stores}

    def _store_has_all_items(self, store_id: str, items: List[Dict[str, Any]]) -> Tuple[bool, List[str]]:
        inv = self.state.hgetall_int(f"inv:{store_id}")
        missing: List[str] = []
        for it in items:
            sku = it["sku"]
            req = int(it["qty"])
            if inv.get(sku, 0) < req:
                missing.append(sku)
        return len(missing) == 0, missing

    def _nearest_free_rider(self, store_lat: float, store_lon: float, store_id: str) -> Optional[Dict[str, Any]]:
        free_riders = [r for r in self.riders.values() if r["status"] == "free"]
        if not free_riders:
            return None
        free_riders.sort(
            key=lambda r: (
                0 if r["store_id"] == store_id else 1,
                haversine_km(store_lat, store_lon, r["lat"], r["lon"]),
            )
        )
        return free_riders[0]

    def _store_load_pct(self, store_id: str) -> float:
        active_for_store = sum(
            1 for o in self.active_orders.values() if o["store_id"] == store_id and o["status"] != "delivered"
        )
        return min(1.0, 0.25 + active_for_store * 0.12)

    def find_eligible_store_and_eta(
        self,
        lat: float,
        lon: float,
        items: List[Dict[str, Any]],
        weather: str = "clear",
        sim_hour: int = 19,
    ) -> Dict[str, Any]:
        ranked_stores = sorted(
            self.stores,
            key=lambda s: haversine_km(lat, lon, s["lat"], s["lon"]),
        )
        preferred_store = ranked_stores[0]
        chosen_store = None
        missing_in_preferred: List[str] = []

        for idx, s in enumerate(ranked_stores):
            ok, missing = self._store_has_all_items(s["store_id"], items)
            if idx == 0:
                missing_in_preferred = missing
            if ok:
                chosen_store = s
                break

        if chosen_store is None:
            return {
                "eligible": False,
                "preferred_store": preferred_store,
                "missing_in_preferred": missing_in_preferred,
                "error": "No dark store currently holds all requested items in sufficient quantity.",
            }

        rerouted = chosen_store["store_id"] != preferred_store["store_id"]
        dist_km = haversine_km(chosen_store["lat"], chosen_store["lon"], lat, lon)
        free_nearby = sum(
            1
            for r in self.riders.values()
            if r["status"] == "free" and haversine_km(chosen_store["lat"], chosen_store["lon"], r["lat"], r["lon"]) <= 3.5
        )
        item_count = sum(int(it["qty"]) for it in items)
        store_load = self._store_load_pct(chosen_store["store_id"])
        eta_min = self.ai.predict_eta(
            distance_km=dist_km,
            item_count=item_count,
            unique_skus=len(items),
            store_load_pct=store_load,
            free_riders_nearby=max(1, free_nearby),
            hour=sim_hour,
            is_weekend=datetime.now().weekday() >= 5,
            weather=weather,
        )

        return {
            "eligible": True,
            "store": chosen_store,
            "preferred_store": preferred_store,
            "rerouted": rerouted,
            "missing_in_preferred": missing_in_preferred,
            "distance_km": round(dist_km, 2),
            "free_riders_nearby": free_nearby,
            "predicted_eta_min": eta_min,
            "sla_promise_min": SLA_MINUTES,
        }

    def place_order(
        self,
        customer_id: str,
        customer_name: str,
        lat: float,
        lon: float,
        items: List[Dict[str, Any]],
        weather: str = "clear",
        sim_hour: int = 19,
        source: str = "customer_app",
    ) -> Dict[str, Any]:
        with self._lock:
            routing = self.find_eligible_store_and_eta(lat, lon, items, weather=weather, sim_hour=sim_hour)
            if not routing["eligible"]:
                return {"accepted": False, "reason": routing["error"]}

            chosen_store = routing["store"]
            preferred_store = routing["preferred_store"]
            store_id = chosen_store["store_id"]
            order_id = f"QC-{uuid.uuid4().hex[:7].upper()}"
            now = datetime.now(timezone.utc)

            enriched_items = []
            cart_value = 0.0
            for it in items:
                sku = it["sku"]
                qty = int(it["qty"])
                meta = self.sku_map.get(sku, {})
                price = float(meta.get("unit_price_inr", 80.0))
                cart_value += price * qty
                enriched_items.append(
                    {
                        "sku": sku,
                        "name": meta.get("name", sku),
                        "category": meta.get("category", "General"),
                        "qty": qty,
                        "price": price,
                    }
                )
                inv_evt = {
                    "event_id": f"INV-{uuid.uuid4().hex[:10].upper()}",
                    "store_id": store_id,
                    "sku": sku,
                    "qty_change": -qty,
                    "reason": "sale",
                    "timestamp": now.isoformat(),
                }
                self.broker.publish(TOPICS["inventory"], key=store_id, value=inv_evt)

            rider = self._nearest_free_rider(chosen_store["lat"], chosen_store["lon"], store_id)
            rider_id = rider["rider_id"] if rider else "DISPATCH-QUEUE"
            rider_name = rider["rider_name"] if rider else "Assigning..."
            if rider:
                rider["status"] = "busy"
                rider["current_order_id"] = order_id
                rider["lat"] = chosen_store["lat"]
                rider["lon"] = chosen_store["lon"]
                rider["target_lat"] = lat
                rider["target_lon"] = lon
                rider["progress"] = 0.0

            order_record = {
                "order_id": order_id,
                "customer_id": customer_id,
                "customer_name": customer_name,
                "store_id": store_id,
                "store_name": chosen_store["store_name"],
                "zone": chosen_store["zone"],
                "preferred_store_id": preferred_store["store_id"],
                "preferred_store_name": preferred_store["store_name"],
                "rerouted": routing["rerouted"],
                "missing_in_preferred": routing["missing_in_preferred"],
                "rider_id": rider_id,
                "rider_name": rider_name,
                "rider_lat": chosen_store["lat"],
                "rider_lon": chosen_store["lon"],
                "store_lat": chosen_store["lat"],
                "store_lon": chosen_store["lon"],
                "lat": round(lat, 6),
                "lon": round(lon, 6),
                "h3_index": latlng_to_h3(lat, lon, H3_RESOLUTION),
                "items": enriched_items,
                "cart_value": round(cart_value, 2),
                "distance_km": routing["distance_km"],
                "predicted_eta_min": routing["predicted_eta_min"],
                "elapsed_min": 0.1,
                "sla_status": "ON_TRACK",
                "status": "placed",
                "weather": weather,
                "source": source,
                "created_at": now.isoformat(),
                "timestamp": now.isoformat(),
                "demo_ticks_needed": max(6, int(round(routing["predicted_eta_min"] * 2.2))),
                "demo_ticks_elapsed": 0,
            }
            self.active_orders[order_id] = order_record
            self.recent_orders.appendleft(order_record)

        self.broker.publish(TOPICS["orders"], key=store_id, value=dict(order_record))
        return {"accepted": True, "order": order_record}

    def seed_sla_risk_orders(self) -> None:
        with self._lock:
            existing_seeded = [o for o in self.active_orders.values() if o.get("source") == "rain_sla_demo"]
            if existing_seeded:
                return
            for idx, sid in enumerate(["DS-01", "DS-02"]):
                store = self.store_map[sid]
                order_id = f"QC-SLA{idx + 1:03d}"
                age_min = 9.2 if idx == 0 else 10.6
                created = datetime.now(timezone.utc) - timedelta(minutes=age_min)
                cust_lat = store["lat"] + 0.015
                cust_lon = store["lon"] - 0.012
                rider = self._nearest_free_rider(store["lat"], store["lon"], sid)
                rid = rider["rider_id"] if rider else f"RDR-90{idx}"
                rname = rider["rider_name"] if rider else "Vikram Patil"
                if rider:
                    rider["status"] = "busy"
                    rider["current_order_id"] = order_id
                    rider["target_lat"] = cust_lat
                    rider["target_lon"] = cust_lon
                    rider["progress"] = 0.72
                rec = {
                    "order_id": order_id,
                    "customer_id": f"CUST-0090{idx}",
                    "customer_name": fake.name(),
                    "store_id": sid,
                    "store_name": store["store_name"],
                    "zone": store["zone"],
                    "preferred_store_id": sid,
                    "preferred_store_name": store["store_name"],
                    "rerouted": False,
                    "missing_in_preferred": [],
                    "rider_id": rid,
                    "rider_name": rname,
                    "rider_lat": store["lat"] + 0.01,
                    "rider_lon": store["lon"] - 0.008,
                    "store_lat": store["lat"],
                    "store_lon": store["lon"],
                    "lat": round(cust_lat, 6),
                    "lon": round(cust_lon, 6),
                    "h3_index": latlng_to_h3(cust_lat, cust_lon, H3_RESOLUTION),
                    "items": [{"sku": "SKU-0001", "name": "Tata Tea Assam Gold Tea (250g)", "qty": 1, "price": 145.0}],
                    "cart_value": 145.0,
                    "distance_km": 2.1,
                    "predicted_eta_min": 9.4,
                    "elapsed_min": age_min,
                    "sla_status": "BREACHED" if age_min > 10.0 else "AT_RISK",
                    "status": "out_for_delivery",
                    "weather": "heavy_rain",
                    "source": "rain_sla_demo",
                    "created_at": created.isoformat(),
                    "timestamp": datetime.now(timezone.utc).isoformat(),
                    "demo_ticks_needed": 16,
                    "demo_ticks_elapsed": 11,
                }
                self.active_orders[order_id] = rec
                self.recent_orders.appendleft(rec)

    def advance_riders_tick(self, weather: str = "clear") -> List[Dict[str, Any]]:
        completed_events: List[Dict[str, Any]] = []
        with self._lock:
            for rider in self.riders.values():
                if rider["status"] == "busy" and rider["current_order_id"]:
                    oid = rider["current_order_id"]
                    order = self.active_orders.get(oid)
                    if not order:
                        rider["status"] = "free"
                        rider["current_order_id"] = None
                        continue

                    order["demo_ticks_elapsed"] += 1
                    prog = min(1.0, order["demo_ticks_elapsed"] / max(order["demo_ticks_needed"], 1))
                    rider["progress"] = prog
                    rider["lat"] = round(order["store_lat"] + (order["lat"] - order["store_lat"]) * prog, 6)
                    rider["lon"] = round(order["store_lon"] + (order["lon"] - order["store_lon"]) * prog, 6)
                    order["rider_lat"] = rider["lat"]
                    order["rider_lon"] = rider["lon"]
                    if prog > 0.25 and order["status"] == "placed":
                        order["status"] = "out_for_delivery"

                    if prog >= 1.0:
                        now = datetime.now(timezone.utc)
                        order["status"] = "delivered"
                        order["timestamp"] = now.isoformat()
                        created = datetime.fromisoformat(order["created_at"].replace("Z", "+00:00"))
                        actual_min = max(order["predicted_eta_min"] * self.rng.uniform(0.88, 1.08), (now - created).total_seconds() / 60.0)
                        order["elapsed_min"] = round(actual_min, 2)
                        order["sla_status"] = "BREACHED" if actual_min > SLA_MINUTES else "MET"
                        completed_events.append(dict(order))
                        self.active_orders.pop(oid, None)

                        rider["status"] = "free"
                        rider["current_order_id"] = None
                        rider["target_lat"] = None
                        rider["target_lon"] = None
                        rider["progress"] = 0.0
                else:
                    rider["lat"] = round(rider["home_lat"] + self.rng.uniform(-0.006, 0.006), 6)
                    rider["lon"] = round(rider["home_lon"] + self.rng.uniform(-0.006, 0.006), 6)

            rider_snapshot = [dict(r) for r in self.riders.values()]

        for evt in completed_events:
            self.broker.publish(TOPICS["orders"], key=evt["store_id"], value=evt)

        return rider_snapshot

    def restock_sku(self, store_id: str, sku: str, qty: int) -> Dict[str, Any]:
        evt = {
            "event_id": f"INV-{uuid.uuid4().hex[:10].upper()}",
            "store_id": store_id,
            "sku": sku,
            "qty_change": int(qty),
            "reason": "restock",
            "timestamp": datetime.now(timezone.utc).isoformat(),
        }
        self.broker.publish(TOPICS["inventory"], key=store_id, value=evt)
        new_qty = self.state.hget_int(f"inv:{store_id}", sku, 0)
        return {"store_id": store_id, "sku": sku, "added": qty, "new_stock": new_qty}

    def get_active_orders(self) -> List[Dict[str, Any]]:
        with self._lock:
            return sorted(self.active_orders.values(), key=lambda o: o["created_at"], reverse=True)

    def get_recent_orders(self, limit: int = 35) -> List[Dict[str, Any]]:
        with self._lock:
            return list(self.recent_orders)[:limit]

    def get_order(self, order_id: str) -> Optional[Dict[str, Any]]:
        with self._lock:
            if order_id in self.active_orders:
                return dict(self.active_orders[order_id])
            for o in self.recent_orders:
                if o["order_id"] == order_id:
                    return dict(o)
        return None

    def get_riders(self) -> List[Dict[str, Any]]:
        with self._lock:
            return [dict(r) for r in self.riders.values()]
