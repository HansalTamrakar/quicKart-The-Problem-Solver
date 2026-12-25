"""QuickCart Platform Engine: coordinates Broker, StateStore, StreamETL, BatchETL, Simulator, and Push Streams."""
from __future__ import annotations

import asyncio
import threading
import time
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Set

import pandas as pd

from backend.batch.batch_etl import run_batch_etl
from backend.config import GOLD_DIR, REFERENCE_DIR
from backend.ml.inference import QuickCartAI
from backend.services.order_service import OrderService
from backend.streaming.broker import PartitionedBroker
from backend.streaming.simulator import RAIN_RUSH_HERO_SKUS, LiveSimulator
from backend.streaming.state_store import StateStore
from backend.streaming.stream_etl import StreamETL


class QuickCartEngine:
    """Singleton orchestrator powering API, WebSockets, SSE, and background Big Data jobs."""

    def __init__(self) -> None:
        self.broker = PartitionedBroker()
        self.state = StateStore()
        self.ai = QuickCartAI()
        self.order_service = OrderService(self.broker, self.state, self.ai)
        self.stream_etl = StreamETL(self.broker, self.state)
        self.simulator = LiveSimulator(self.broker, self.order_service, self.state)

        self.stores_df = pd.read_parquet(REFERENCE_DIR / "dark_stores.parquet")
        self.catalogue_df = pd.read_parquet(REFERENCE_DIR / "product_catalogue.parquet")

        self.batch_summary: Dict[str, Any] = {}
        self.restock_list: List[Dict[str, Any]] = []
        self._running = False
        self._maint_thread: Optional[threading.Thread] = None

        self._loop: Optional[asyncio.AbstractEventLoop] = None
        self._ops_queues: Set[asyncio.Queue] = set()
        self._customer_queues: Set[asyncio.Queue] = set()
        self._lock = threading.Lock()
        self._batch_lock = threading.Lock()

        self.stream_etl.register_push_listener(self._on_stream_event)

    def start(self, loop: Optional[asyncio.AbstractEventLoop] = None) -> None:
        if loop is not None:
            self._loop = loop
        if self._running:
            return
        self._running = True

        self.refresh_batch_etl()
        self.simulator.start()

        self._maint_thread = threading.Thread(target=self._maintenance_loop, daemon=True, name="quickcart-maint")
        self._maint_thread.start()

    def stop(self) -> None:
        self._running = False
        self.simulator.stop()
        self.stream_etl.flush_bronze()

    def _broadcast(self, target: str, message: Dict[str, Any]) -> None:
        if self._loop is None or self._loop.is_closed():
            return
        queues = self._ops_queues if target == "ops" else self._customer_queues
        for q in list(queues):
            try:
                self._loop.call_soon_threadsafe(self._safe_put, q, message)
            except Exception:
                pass

    @staticmethod
    def _safe_put(q: asyncio.Queue, item: Dict[str, Any]) -> None:
        if q.full():
            try:
                q.get_nowait()
            except asyncio.QueueEmpty:
                pass
        try:
            q.put_nowait(item)
        except asyncio.QueueFull:
            pass

    def _on_stream_event(self, event_type: str, payload: Dict[str, Any]) -> None:
        if event_type in ("alert", "order_event", "inventory_update"):
            self._broadcast("ops", {"type": event_type, "data": payload})
        if event_type in ("order_event", "inventory_update"):
            self._broadcast("customer", {"type": event_type, "data": payload})

    def refresh_batch_etl(self) -> Dict[str, Any]:
        with self._batch_lock:
            self.stream_etl.flush_bronze()
            inv = self.order_service.get_all_inventory_snapshot()
            vel = self.stream_etl.get_sales_velocity()
            summary = run_batch_etl(
                ai_engine=self.ai,
                live_inventory=inv,
                sales_velocity=vel,
                weather=self.simulator.weather,
                sim_hour=self.simulator.sim_hour,
            )
            restock_path = GOLD_DIR / "demand_forecast_4h.parquet"
            if restock_path.exists():
                self.restock_list = pd.read_parquet(restock_path).head(50).to_dict("records")
            else:
                self.restock_list = self.ai.generate_restock_list(
                    live_inventory=inv,
                    recent_sales_velocity=vel,
                    weather=self.simulator.weather,
                    hour=self.simulator.sim_hour,
                    top_n=50,
                    focus_skus=RAIN_RUSH_HERO_SKUS,
                )
            self.batch_summary = summary
            return summary

    def _maintenance_loop(self) -> None:
        tick = 0
        while self._running:
            try:
                tick += 1
                active = self.order_service.get_active_orders()
                self.stream_etl.check_sla_breaches(active)

                if self._ops_queues:
                    self._broadcast("ops", {"type": "ops_snapshot", "data": self.get_ops_snapshot()})
                if self._customer_queues:
                    self._broadcast(
                        "customer",
                        {
                            "type": "customer_pulse",
                            "data": {
                                "weather": self.simulator.weather,
                                "rain_rush_active": self.simulator.rain_rush_active,
                                "sim_hour": self.simulator.sim_hour,
                                "active_orders": self.order_service.get_active_orders()[:15],
                            },
                        },
                    )

                if tick % 10 == 0:
                    self.refresh_batch_etl()
            except Exception:
                pass
            time.sleep(1.5)

    def register_queue(self, channel: str) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue(maxsize=40)
        if channel == "ops":
            self._ops_queues.add(q)
        else:
            self._customer_queues.add(q)
        return q

    def unregister_queue(self, channel: str, q: asyncio.Queue) -> None:
        if channel == "ops":
            self._ops_queues.discard(q)
        else:
            self._customer_queues.discard(q)

    def get_store_heatmap(self) -> List[Dict[str, Any]]:
        focus_cats = ["Tea & Coffee", "Snacks & Namkeen", "Bread & Bakery", "Dairy & Eggs", "Instant & Frozen"]
        cat_skus: Dict[str, List[str]] = {}
        for c in focus_cats:
            cat_skus[c] = self.catalogue_df[self.catalogue_df["category"] == c].head(15)["sku"].tolist()

        riders = self.order_service.get_riders()
        active = self.order_service.get_active_orders()
        rows: List[Dict[str, Any]] = []
        for s in self.stores_df.to_dict("records"):
            sid = s["store_id"]
            inv = self.state.hgetall_int(f"inv:{sid}")
            cat_health = {}
            low_count = 0
            out_count = 0
            for c, skus in cat_skus.items():
                vals = [inv.get(sku, 0) for sku in skus]
                avg_stock = round(sum(vals) / max(len(vals), 1), 1)
                cat_health[c] = avg_stock
            for sku in self.catalogue_df.head(120)["sku"].tolist():
                q = inv.get(sku, 0)
                if q <= 0:
                    out_count += 1
                elif q <= 10:
                    low_count += 1
            store_riders = [r for r in riders if r["store_id"] == sid]
            free_r = sum(1 for r in store_riders if r["status"] == "free")
            active_o = sum(1 for o in active if o["store_id"] == sid)
            rows.append(
                {
                    **s,
                    "free_riders": free_r,
                    "total_riders": len(store_riders),
                    "active_orders": active_o,
                    "low_stock_skus": low_count,
                    "out_of_stock_skus": out_count,
                    "category_avg_stock": cat_health,
                }
            )
        return rows

    def get_gold_analytics(self) -> Dict[str, Any]:
        rev_path = GOLD_DIR / "orders_revenue_hourly.parquet"
        sla_path = GOLD_DIR / "sla_adherence_daily.parquet"
        stock_path = GOLD_DIR / "stockout_rate_daily.parquet"

        rev_rows = []
        if rev_path.exists():
            df = pd.read_parquet(rev_path)
            by_store = (
                df.groupby(["store_id", "store_name", "zone"], as_index=False)
                .agg(
                    total_orders=("total_orders", "sum"),
                    delivered_orders=("delivered_orders", "sum"),
                    rerouted_orders=("rerouted_orders", "sum"),
                    revenue_inr=("revenue_inr", "sum"),
                )
                .sort_values("revenue_inr", ascending=False)
            )
            by_store["revenue_inr"] = by_store["revenue_inr"].round(0)
            rev_rows = by_store.head(10).to_dict("records")

        sla_rows = []
        overall_sla = 0.0
        if sla_path.exists():
            sdf = pd.read_parquet(sla_path)
            overall_sla = round(float(sdf["sla_met_orders"].sum() / max(sdf["delivered_orders"].sum(), 1) * 100.0), 2)
            sla_rows = sdf.head(10).to_dict("records")

        stock_rows = []
        if stock_path.exists():
            stdf = pd.read_parquet(stock_path)
            stock_rows = stdf.sort_values("stockout_rate_pct", ascending=False).head(10).to_dict("records")

        return {
            "overall_sla_adherence_pct": overall_sla,
            "top_stores_revenue": rev_rows,
            "sla_daily": sla_rows,
            "stockout_daily": stock_rows,
        }

    def get_ops_snapshot(self) -> Dict[str, Any]:
        active = self.order_service.get_active_orders()
        self.stream_etl.check_sla_breaches(active)
        riders = self.order_service.get_riders()
        return {
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "scenario": {
                "rain_rush_active": self.simulator.rain_rush_active,
                "weather": self.simulator.weather,
                "sim_hour": self.simulator.sim_hour,
            },
            "kpis": {
                "active_orders_count": len(active),
                "free_riders": sum(1 for r in riders if r["status"] == "free"),
                "busy_riders": sum(1 for r in riders if r["status"] == "busy"),
                "rerouted_active": sum(1 for o in active if o.get("rerouted")),
                "sla_breached_active": sum(1 for o in active if o.get("sla_status") == "BREACHED"),
                "sla_at_risk_active": sum(1 for o in active if o.get("sla_status") == "AT_RISK"),
                "alerts_count": len(self.stream_etl.get_alerts(100)),
            },
            "store_heatmap": self.get_store_heatmap(),
            "active_orders": active[:30],
            "recent_orders": self.order_service.get_recent_orders(25),
            "alerts": self.stream_etl.get_alerts(35),
            "funnel_5m": self.stream_etl.get_funnel_5m()[:12],
            "restock_list": self.restock_list[:30],
            "riders": riders,
            "pipeline": {
                "broker": self.broker.metrics(),
                "state_backend": self.state.backend_type,
                "bronze_written": self.stream_etl.bronze_stats(),
                "batch_etl": self.batch_summary,
                "ml_models": self.ai.training_summary,
            },
            "gold": self.get_gold_analytics(),
        }
