"""Bronze -> Silver -> Gold Batch ETL Pipeline for QuickCart (Parquet Lakehouse).

Produces daily & hourly Gold Parquet tables:
1. orders_revenue_hourly.parquet
2. stockout_rate_daily.parquet
3. sla_adherence_daily.parquet
4. demand_forecast_4h.parquet (via Batch AI forecaster)
"""
from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional

import numpy as np
import pandas as pd

from backend.config import BRONZE_DIR, GOLD_DIR, REFERENCE_DIR, SILVER_DIR, SLA_MINUTES

_HIST_CACHE: Optional[Dict[str, Any]] = None


def _get_hist_baseline() -> Dict[str, Any]:
    global _HIST_CACHE
    if _HIST_CACHE is not None:
        return _HIST_CACHE

    stores_df = pd.read_parquet(REFERENCE_DIR / "dark_stores.parquet")
    store_meta = stores_df.set_index("store_id")[["store_name", "zone"]].to_dict("index")

    hist_df = pd.read_parquet(REFERENCE_DIR / "order_history_60d.parquet")
    hist_df["order_ts"] = pd.to_datetime(hist_df["order_timestamp"], utc=True, errors="coerce")
    hist_df["rerouted"] = False
    hist_df["elapsed_min"] = hist_df["delivery_time_min"]

    common_cols = [
        "order_id",
        "customer_id",
        "store_id",
        "cart_value",
        "lat",
        "lon",
        "h3_index",
        "status",
        "rerouted",
        "weather",
        "delivery_time_min",
        "sla_met",
        "order_ts",
        "date",
        "hour",
    ]
    hist_silver = hist_df[common_cols].copy()
    hist_silver["store_name"] = hist_silver["store_id"].map(lambda s: store_meta.get(s, {}).get("store_name", s))
    hist_silver["zone"] = hist_silver["store_id"].map(lambda s: store_meta.get(s, {}).get("zone", ""))

    _HIST_CACHE = {
        "store_meta": store_meta,
        "common_cols": common_cols,
        "hist_silver": hist_silver,
    }
    return _HIST_CACHE


def _read_parquet_tree(folder: Path) -> pd.DataFrame:
    if not folder.exists():
        return pd.DataFrame()
    files = list(folder.rglob("*.parquet"))
    if not files:
        return pd.DataFrame()
    dfs = [pd.read_parquet(f) for f in files]
    return pd.concat(dfs, ignore_index=True) if dfs else pd.DataFrame()


def run_batch_etl(
    ai_engine: Optional[Any] = None,
    live_inventory: Optional[Dict[str, Dict[str, int]]] = None,
    sales_velocity: Optional[Dict[str, Dict[str, int]]] = None,
    weather: str = "clear",
    sim_hour: int = 19,
) -> Dict[str, Any]:
    """Execute Bronze -> Silver -> Gold Parquet transformation and refresh Gold tables."""
    baseline = _get_hist_baseline()
    store_meta = baseline["store_meta"]
    common_cols = baseline["common_cols"]
    hist_silver = baseline["hist_silver"]

    bronze_orders = _read_parquet_tree(BRONZE_DIR / "order_events")
    bronze_inv = _read_parquet_tree(BRONZE_DIR / "inventory_events")

    if not bronze_orders.empty:
        bo = bronze_orders.copy()
        bo["order_ts"] = pd.to_datetime(bo["timestamp"], utc=True, errors="coerce")
        bo["date"] = bo["order_ts"].dt.strftime("%Y-%m-%d")
        bo["hour"] = bo["order_ts"].dt.hour
        bo["delivery_time_min"] = np.where(
            bo["elapsed_min"] > 0, bo["elapsed_min"], bo["predicted_eta_min"]
        )
        bo["sla_met"] = (bo["status"] == "delivered") & (bo["delivery_time_min"] <= SLA_MINUTES)
        bo = bo.sort_values("order_ts").drop_duplicates(subset=["order_id"], keep="last")
        bo = bo[common_cols].copy()
        bo["store_name"] = bo["store_id"].map(lambda s: store_meta.get(s, {}).get("store_name", s))
        bo["zone"] = bo["store_id"].map(lambda s: store_meta.get(s, {}).get("zone", ""))
        silver_orders = pd.concat([hist_silver, bo], ignore_index=True).drop_duplicates(
            subset=["order_id"], keep="last"
        )
    else:
        silver_orders = hist_silver

    silver_orders.to_parquet(SILVER_DIR / "orders_enriched.parquet", index=False)

    if not bronze_inv.empty:
        silver_inv = bronze_inv.drop_duplicates(subset=["event_id"], keep="last").copy()
        silver_inv["event_ts"] = pd.to_datetime(silver_inv["timestamp"], utc=True, errors="coerce")
        silver_inv["date"] = silver_inv["event_ts"].dt.strftime("%Y-%m-%d")
        silver_inv["is_stockout"] = silver_inv["post_qty"] <= 0
        silver_inv.to_parquet(SILVER_DIR / "inventory_ledger.parquet", index=False)
    else:
        silver_inv = pd.DataFrame(
            columns=["event_id", "store_id", "sku", "qty_change", "post_qty", "reason", "date", "is_stockout"]
        )
        silver_inv.to_parquet(SILVER_DIR / "inventory_ledger.parquet", index=False)

    # --- SILVER -> GOLD: Orders & Revenue by Store and Hour (Vectorized) ---
    so = silver_orders.assign(
        _delivered=(silver_orders["status"] == "delivered").astype("int64"),
        _cancelled=(silver_orders["status"] == "cancelled").astype("int64"),
        _rerouted=silver_orders["rerouted"].astype("int64"),
    )
    orders_rev_hourly = (
        so.groupby(["date", "hour", "store_id", "store_name", "zone"], as_index=False)
        .agg(
            total_orders=("order_id", "count"),
            delivered_orders=("_delivered", "sum"),
            cancelled_orders=("_cancelled", "sum"),
            rerouted_orders=("_rerouted", "sum"),
            revenue_inr=("cart_value", "sum"),
        )
        .sort_values(["date", "hour", "store_id"], ascending=[False, False, True])
    )
    orders_rev_hourly["revenue_inr"] = orders_rev_hourly["revenue_inr"].round(2)
    orders_rev_hourly.to_parquet(GOLD_DIR / "orders_revenue_hourly.parquet", index=False)

    # --- SILVER -> GOLD: SLA Adherence Daily ---
    delivered = so[so["_delivered"] == 1].assign(
        _sla_met=so.loc[so["_delivered"] == 1, "sla_met"].astype("int64")
    )
    sla_daily = (
        delivered.groupby(["date", "store_id", "store_name"], as_index=False)
        .agg(
            delivered_orders=("order_id", "count"),
            sla_met_orders=("_sla_met", "sum"),
            avg_delivery_min=("delivery_time_min", "mean"),
        )
        .sort_values(["date", "store_id"], ascending=[False, True])
    )
    p95_series = (
        delivered.groupby(["date", "store_id", "store_name"])["delivery_time_min"]
        .quantile(0.95)
        .reset_index(name="p95_delivery_min")
    )
    sla_daily = sla_daily.merge(p95_series, on=["date", "store_id", "store_name"], how="left")
    sla_daily["sla_breached_orders"] = sla_daily["delivered_orders"] - sla_daily["sla_met_orders"]
    sla_daily["sla_adherence_pct"] = (
        (sla_daily["sla_met_orders"] / sla_daily["delivered_orders"].clip(lower=1)) * 100.0
    ).round(2)
    sla_daily["avg_delivery_min"] = sla_daily["avg_delivery_min"].round(2)
    sla_daily["p95_delivery_min"] = sla_daily["p95_delivery_min"].round(2)
    sla_daily.to_parquet(GOLD_DIR / "sla_adherence_daily.parquet", index=False)

    # --- SILVER -> GOLD: Stock-Out Rate Daily ---
    today_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    stockout_rows: List[Dict[str, Any]] = []
    if not silver_inv.empty:
        si = silver_inv.assign(_stockout=silver_inv["is_stockout"].astype("int64"))
        inv_agg = si.groupby(["date", "store_id"], as_index=False).agg(
            inventory_events=("event_id", "count"),
            stockout_events=("_stockout", "sum"),
        )
        for row in inv_agg.itertuples(index=False):
            rate = round((row.stockout_events / max(row.inventory_events, 1)) * 100.0, 2)
            stockout_rows.append(
                {
                    "date": row.date,
                    "store_id": row.store_id,
                    "store_name": store_meta.get(row.store_id, {}).get("store_name", row.store_id),
                    "inventory_events": int(row.inventory_events),
                    "stockout_events": int(row.stockout_events),
                    "stockout_rate_pct": rate,
                }
            )
    elif live_inventory:
        for sid, sku_map in live_inventory.items():
            total_skus = max(len(sku_map), 1)
            zeros = sum(1 for q in sku_map.values() if q <= 0)
            stockout_rows.append(
                {
                    "date": today_str,
                    "store_id": sid,
                    "store_name": store_meta.get(sid, {}).get("store_name", sid),
                    "inventory_events": total_skus,
                    "stockout_events": zeros,
                    "stockout_rate_pct": round((zeros / total_skus) * 100.0, 2),
                }
            )
    stockout_df = pd.DataFrame(stockout_rows)
    if not stockout_df.empty:
        stockout_df.to_parquet(GOLD_DIR / "stockout_rate_daily.parquet", index=False)

    # --- GOLD: 4-Hour Demand Forecast & Restock List ---
    restock_rows: List[Dict[str, Any]] = []
    if ai_engine is not None and live_inventory is not None:
        restock_rows = ai_engine.generate_restock_list(
            live_inventory=live_inventory,
            recent_sales_velocity=sales_velocity,
            weather=weather,
            hour=sim_hour,
            top_n=80,
        )
        if restock_rows:
            pd.DataFrame(restock_rows).to_parquet(GOLD_DIR / "demand_forecast_4h.parquet", index=False)

    return {
        "last_run_at": datetime.now(timezone.utc).isoformat(),
        "bronze_orders_live": len(bronze_orders),
        "bronze_inventory_live": len(bronze_inv),
        "silver_orders_total": len(silver_orders),
        "gold_orders_revenue_rows": len(orders_rev_hourly),
        "gold_sla_daily_rows": len(sla_daily),
        "gold_stockout_rows": len(stockout_df),
        "gold_restock_rows": len(restock_rows),
    }
