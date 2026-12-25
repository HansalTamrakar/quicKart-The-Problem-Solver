"""Stream ETL Engine for QuickCart.

Consumes order_event, inventory_event, and rider_location streams from the 3-partition broker:
1. Maintains live stock per store per SKU in Redis/StateStore.
2. Calculates 5-minute tumbling window order funnel per store.
3. Generates real-time low-stock and >10-minute SLA-breach alerts.
4. Persists streaming micro-batches to Lakehouse Bronze Parquet tables.
"""
from __future__ import annotations

import json
import threading
import uuid
from collections import defaultdict, deque
from datetime import datetime, timezone
from typing import Any, Callable, Deque, Dict, List, Optional

import pandas as pd

from backend.config import BRONZE_DIR, LOW_STOCK_THRESHOLD, REFERENCE_DIR, SLA_MINUTES, TOPICS, WINDOW_MINUTES
from backend.streaming.broker import PartitionedBroker
from backend.streaming.state_store import StateStore


class StreamETL:
    """Real-time Stream ETL processor with 5-min window aggregation, alerting, and Bronze sink."""

    def __init__(self, broker: PartitionedBroker, state: StateStore) -> None:
        self.broker = broker
        self.state = state
        self._lock = threading.Lock()

        stores_df = pd.read_parquet(REFERENCE_DIR / "dark_stores.parquet")
        catalogue_df = pd.read_parquet(REFERENCE_DIR / "product_catalogue.parquet")
        self.store_names = dict(zip(stores_df["store_id"], stores_df["store_name"]))
        self.store_zones = dict(zip(stores_df["store_id"], stores_df["zone"]))
        self.sku_meta = catalogue_df.set_index("sku")[["name", "category", "reorder_threshold", "is_rain_rush_item"]].to_dict("index")

        self._window_funnel: Dict[str, Dict[str, Dict[str, Any]]] = defaultdict(dict)
        self._sales_velocity_5m: Dict[str, Dict[str, int]] = defaultdict(lambda: defaultdict(int))
        self._alerts: Deque[Dict[str, Any]] = deque(maxlen=150)
        self._alert_dedup: Dict[str, float] = {}

        self._bronze_orders: List[Dict[str, Any]] = []
        self._bronze_inventory: List[Dict[str, Any]] = []
        self._bronze_riders: List[Dict[str, Any]] = []
        self._bronze_written_counts = {"orders": 0, "inventory": 0, "riders": 0}

        self._push_listeners: List[Callable[[str, Dict[str, Any]], None]] = []

        self.broker.subscribe(TOPICS["orders"], self._on_order_event)
        self.broker.subscribe(TOPICS["inventory"], self._on_inventory_event)
        self.broker.subscribe(TOPICS["riders"], self._on_rider_event)

    def register_push_listener(self, fn: Callable[[str, Dict[str, Any]], None]) -> None:
        self._push_listeners.append(fn)

    def _notify(self, event_type: str, payload: Dict[str, Any]) -> None:
        for fn in list(self._push_listeners):
            try:
                fn(event_type, payload)
            except Exception:
                pass

    @staticmethod
    def _window_key(ts_iso: str) -> str:
        try:
            dt = datetime.fromisoformat(ts_iso.replace("Z", "+00:00"))
        except Exception:
            dt = datetime.now(timezone.utc)
        minute_bucket = (dt.minute // WINDOW_MINUTES) * WINDOW_MINUTES
        return dt.replace(minute=minute_bucket, second=0, microsecond=0).strftime("%H:%M")

    def _emit_alert(
        self,
        alert_type: str,
        severity: str,
        store_id: str,
        message: str,
        dedup_key: str,
        extra: Optional[Dict[str, Any]] = None,
    ) -> None:
        now_ts = datetime.now(timezone.utc).timestamp()
        with self._lock:
            last_ts = self._alert_dedup.get(dedup_key, 0.0)
            if now_ts - last_ts < 20.0:
                return
            self._alert_dedup[dedup_key] = now_ts
            alert = {
                "alert_id": f"ALT-{uuid.uuid4().hex[:8].upper()}",
                "alert_type": alert_type,
                "severity": severity,
                "store_id": store_id,
                "store_name": self.store_names.get(store_id, store_id),
                "zone": self.store_zones.get(store_id, ""),
                "message": message,
                "timestamp": datetime.now(timezone.utc).isoformat(),
                **(extra or {}),
            }
            self._alerts.appendleft(alert)
        self._notify("alert", alert)

    def _on_inventory_event(self, envelope: Dict[str, Any]) -> None:
        evt = envelope["value"]
        store_id = evt["store_id"]
        sku = evt["sku"]
        qty_change = int(evt["qty_change"])
        reason = evt.get("reason", "sale")

        new_qty = self.state.hincrby(f"inv:{store_id}", sku, qty_change)
        meta = self.sku_meta.get(sku, {})
        threshold = int(meta.get("reorder_threshold", LOW_STOCK_THRESHOLD))

        with self._lock:
            if reason == "sale" and qty_change < 0:
                self._sales_velocity_5m[store_id][sku] += abs(qty_change)
            self._bronze_inventory.append(
                {
                    "event_id": evt.get("event_id", ""),
                    "store_id": store_id,
                    "sku": sku,
                    "qty_change": qty_change,
                    "post_qty": new_qty,
                    "reason": reason,
                    "timestamp": evt["timestamp"],
                    "partition": envelope["partition"],
                }
            )
            should_flush = len(self._bronze_inventory) >= 40

        if new_qty <= threshold:
            sev = "CRITICAL" if new_qty <= 3 else "WARNING"
            sku_name = meta.get("name", sku)
            self._emit_alert(
                alert_type="LOW_STOCK",
                severity=sev,
                store_id=store_id,
                message=f"{sku_name} ({sku}) at {new_qty} units in {self.store_names.get(store_id, store_id)}",
                dedup_key=f"low:{store_id}:{sku}",
                extra={"sku": sku, "sku_name": sku_name, "stock": new_qty},
            )

        if should_flush:
            self.flush_bronze()

        self._notify(
            "inventory_update",
            {"store_id": store_id, "sku": sku, "qty": new_qty, "reason": reason},
        )

    def _on_order_event(self, envelope: Dict[str, Any]) -> None:
        evt = envelope["value"]
        store_id = evt["store_id"]
        status = evt["status"]
        win = self._window_key(evt["timestamp"])

        with self._lock:
            bucket = self._window_funnel[win].setdefault(
                store_id,
                {
                    "window": win,
                    "store_id": store_id,
                    "store_name": self.store_names.get(store_id, store_id),
                    "placed": 0,
                    "rerouted": 0,
                    "delivered": 0,
                    "cancelled": 0,
                    "sla_breached": 0,
                    "revenue_inr": 0.0,
                },
            )
            if status == "placed":
                bucket["placed"] += 1
                if evt.get("rerouted"):
                    bucket["rerouted"] += 1
            elif status == "delivered":
                bucket["delivered"] += 1
                bucket["revenue_inr"] = round(bucket["revenue_inr"] + float(evt.get("cart_value", 0.0)), 2)
                if float(evt.get("elapsed_min", 0.0)) > SLA_MINUTES:
                    bucket["sla_breached"] += 1
            elif status == "cancelled":
                bucket["cancelled"] += 1

            self._bronze_orders.append(
                {
                    "order_id": evt["order_id"],
                    "customer_id": evt["customer_id"],
                    "store_id": store_id,
                    "preferred_store_id": evt.get("preferred_store_id", store_id),
                    "rerouted": bool(evt.get("rerouted", False)),
                    "items_json": json.dumps(evt["items"]),
                    "cart_value": float(evt["cart_value"]),
                    "lat": float(evt["lat"]),
                    "lon": float(evt["lon"]),
                    "h3_index": evt.get("h3_index", ""),
                    "status": status,
                    "weather": evt.get("weather", "clear"),
                    "predicted_eta_min": float(evt.get("predicted_eta_min", 7.0)),
                    "elapsed_min": float(evt.get("elapsed_min", 0.0)),
                    "timestamp": evt["timestamp"],
                    "partition": envelope["partition"],
                }
            )
            should_flush = len(self._bronze_orders) >= 25

        if status == "placed" and evt.get("rerouted"):
            pref = evt.get("preferred_store_id", "")
            self._emit_alert(
                alert_type="REROUTE",
                severity="INFO",
                store_id=store_id,
                message=f"Order {evt['order_id']} auto-rerouted {self.store_names.get(pref, pref)} -> {self.store_names.get(store_id, store_id)} (all items in stock)",
                dedup_key=f"reroute:{evt['order_id']}",
                extra={"order_id": evt["order_id"], "from_store": pref, "to_store": store_id},
            )

        if should_flush:
            self.flush_bronze()

        self._notify("order_event", evt)

    def _on_rider_event(self, envelope: Dict[str, Any]) -> None:
        evt = envelope["value"]
        with self._lock:
            self._bronze_riders.append(
                {
                    "rider_id": evt["rider_id"],
                    "store_id": evt["store_id"],
                    "lat": float(evt["lat"]),
                    "lon": float(evt["lon"]),
                    "h3_index": evt.get("h3_index", ""),
                    "status": evt["status"],
                    "current_order_id": evt.get("current_order_id") or "",
                    "speed_kmh": float(evt.get("speed_kmh", 24.0)),
                    "timestamp": evt["timestamp"],
                    "partition": envelope["partition"],
                }
            )
            should_flush = len(self._bronze_riders) >= 80
        if should_flush:
            self.flush_bronze()

    def check_sla_breaches(self, active_orders: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        now = datetime.now(timezone.utc)
        flagged: List[Dict[str, Any]] = []
        for order in active_orders:
            if order["status"] in ("delivered", "cancelled"):
                continue
            created = datetime.fromisoformat(order["created_at"].replace("Z", "+00:00"))
            elapsed_min = (now - created).total_seconds() / 60.0
            order["elapsed_min"] = round(elapsed_min, 2)
            if elapsed_min > SLA_MINUTES:
                order["sla_status"] = "BREACHED"
                flagged.append(order)
                self._emit_alert(
                    alert_type="SLA_BREACH",
                    severity="CRITICAL",
                    store_id=order["store_id"],
                    message=f"SLA BREACH: Order {order['order_id']} at {elapsed_min:.1f}m (>10m) from {self.store_names.get(order['store_id'], order['store_id'])}",
                    dedup_key=f"sla_breach:{order['order_id']}",
                    extra={"order_id": order["order_id"], "elapsed_min": round(elapsed_min, 1)},
                )
            elif elapsed_min >= 8.2:
                order["sla_status"] = "AT_RISK"
                flagged.append(order)
                self._emit_alert(
                    alert_type="SLA_RISK",
                    severity="WARNING",
                    store_id=order["store_id"],
                    message=f"SLA Risk: Order {order['order_id']} at {elapsed_min:.1f}m (approaching 10m promise)",
                    dedup_key=f"sla_risk:{order['order_id']}",
                    extra={"order_id": order["order_id"], "elapsed_min": round(elapsed_min, 1)},
                )
            else:
                order["sla_status"] = "ON_TRACK"
        return flagged

    def flush_bronze(self) -> Dict[str, int]:
        with self._lock:
            orders = list(self._bronze_orders)
            inv = list(self._bronze_inventory)
            riders = list(self._bronze_riders)
            self._bronze_orders.clear()
            self._bronze_inventory.clear()
            self._bronze_riders.clear()

        date_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
        ts_tag = uuid.uuid4().hex[:8]

        if orders:
            out_dir = BRONZE_DIR / "order_events" / f"date={date_str}"
            out_dir.mkdir(parents=True, exist_ok=True)
            pd.DataFrame(orders).to_parquet(out_dir / f"part-{ts_tag}.parquet", index=False)
            self._bronze_written_counts["orders"] += len(orders)

        if inv:
            out_dir = BRONZE_DIR / "inventory_events" / f"date={date_str}"
            out_dir.mkdir(parents=True, exist_ok=True)
            pd.DataFrame(inv).to_parquet(out_dir / f"part-{ts_tag}.parquet", index=False)
            self._bronze_written_counts["inventory"] += len(inv)

        if riders:
            out_dir = BRONZE_DIR / "rider_locations" / f"date={date_str}"
            out_dir.mkdir(parents=True, exist_ok=True)
            pd.DataFrame(riders).to_parquet(out_dir / f"part-{ts_tag}.parquet", index=False)
            self._bronze_written_counts["riders"] += len(riders)

        return dict(self._bronze_written_counts)

    def get_funnel_5m(self) -> List[Dict[str, Any]]:
        with self._lock:
            if not self._window_funnel:
                return []
            latest_win = sorted(self._window_funnel.keys())[-1]
            rows = list(self._window_funnel[latest_win].values())
        for r in rows:
            placed = max(r["placed"], 1)
            r["completion_pct"] = round((r["delivered"] / placed) * 100.0, 1)
        rows.sort(key=lambda x: x["placed"], reverse=True)
        return rows

    def get_alerts(self, limit: int = 40) -> List[Dict[str, Any]]:
        with self._lock:
            return list(self._alerts)[:limit]

    def get_sales_velocity(self) -> Dict[str, Dict[str, int]]:
        with self._lock:
            return {sid: dict(sku_map) for sid, sku_map in self._sales_velocity_5m.items()}

    def bronze_stats(self) -> Dict[str, int]:
        return dict(self._bronze_written_counts)
