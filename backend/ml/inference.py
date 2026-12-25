"""Real-time & Batch AI inference helpers for QuickCart."""
from __future__ import annotations

import json
import math
from typing import Any, Dict, List, Optional

import joblib
import numpy as np
import pandas as pd

from backend.config import MODELS_DIR, REFERENCE_DIR


class QuickCartAI:
    """Loads trained ETA, 4-hour Demand Forecast, and Frequently-Bought-Together models."""

    def __init__(self) -> None:
        self.eta_artifact = joblib.load(MODELS_DIR / "eta_model.joblib")
        self.demand_artifact = joblib.load(MODELS_DIR / "demand_forecast_model.joblib")
        with open(MODELS_DIR / "basket_rules.json", "r", encoding="utf-8") as f:
            self.basket_data = json.load(f)
        with open(MODELS_DIR / "training_summary.json", "r", encoding="utf-8") as f:
            self.training_summary = json.load(f)

        self.stores_df = pd.read_parquet(REFERENCE_DIR / "dark_stores.parquet")
        self.catalogue_df = pd.read_parquet(REFERENCE_DIR / "product_catalogue.parquet")
        self.weather_map = self.eta_artifact["weather_map"]
        self.sku_info = self.catalogue_df.set_index("sku").to_dict("index")
        self.store_info = self.stores_df.set_index("store_id").to_dict("index")

    def predict_eta(
        self,
        distance_km: float,
        item_count: int,
        unique_skus: int,
        store_load_pct: float,
        free_riders_nearby: int,
        hour: int,
        is_weekend: bool = False,
        is_festival: bool = False,
        weather: str = "clear",
    ) -> float:
        w_code = self.weather_map.get(weather, 0)
        X = np.array(
            [
                [
                    float(distance_km),
                    float(item_count),
                    float(unique_skus),
                    float(store_load_pct),
                    float(free_riders_nearby),
                    float(hour),
                    float(int(is_weekend)),
                    float(int(is_festival)),
                    float(w_code),
                ]
            ]
        )
        pred = float(self.eta_artifact["model"].predict(X)[0])
        return round(max(2.5, pred), 1)

    def recommend_basket(self, cart_skus: List[str], limit: int = 5) -> List[Dict[str, Any]]:
        rules = self.basket_data.get("rules", {})
        cart_set = set(cart_skus)
        scored: Dict[str, Dict[str, Any]] = {}

        for sku in cart_skus:
            for rec in rules.get(sku, []):
                cand = rec["sku"]
                if cand in cart_set:
                    continue
                score = rec["confidence"] * rec["lift"]
                if cand not in scored or score > scored[cand]["score"]:
                    scored[cand] = {
                        **rec,
                        "triggered_by": sku,
                        "triggered_by_name": self.sku_info.get(sku, {}).get("name", sku),
                        "score": round(score, 3),
                    }

        if not scored:
            for combo in self.basket_data.get("top_combos", []):
                cand = combo["consequent"]
                if cand not in cart_set and cand in self.sku_info:
                    info = self.sku_info[cand]
                    scored[cand] = {
                        "sku": cand,
                        "name": info["name"],
                        "category": info["category"],
                        "unit_price_inr": info["unit_price_inr"],
                        "confidence": 0.35,
                        "lift": 2.1,
                        "triggered_by": combo["antecedent"],
                        "triggered_by_name": combo["antecedent_name"],
                        "score": 0.75,
                    }

        ranked = sorted(scored.values(), key=lambda x: x["score"], reverse=True)
        return ranked[:limit]

    def generate_restock_list(
        self,
        live_inventory: Dict[str, Dict[str, int]],
        recent_sales_velocity: Optional[Dict[str, Dict[str, int]]] = None,
        weather: str = "clear",
        hour: int = 19,
        is_weekend: bool = False,
        is_festival: bool = False,
        top_n: int = 60,
        focus_skus: Optional[List[str]] = None,
    ) -> List[Dict[str, Any]]:
        model = self.demand_artifact["model"]
        store_idx_map = self.demand_artifact["store_idx_map"]
        cat_codes = self.demand_artifact["cat_codes"]
        w_code = self.demand_artifact["weather_map"].get(weather, 0)
        block_4h = (hour // 4) * 4

        candidate_skus = set(self.catalogue_df.head(180)["sku"].tolist())
        if focus_skus:
            candidate_skus.update(focus_skus)
        if recent_sales_velocity:
            for s_map in recent_sales_velocity.values():
                candidate_skus.update(s_map.keys())
        for store_stock in live_inventory.values():
            for sku, qty in store_stock.items():
                if qty <= 15:
                    candidate_skus.add(sku)

        sku_list = sorted(candidate_skus)
        rows = []
        meta_rows = []

        for store_id in self.stores_df["store_id"].tolist():
            s_idx = store_idx_map.get(store_id, 0)
            store_name = self.store_info[store_id]["store_name"]
            zone = self.store_info[store_id]["zone"]
            stock_map = live_inventory.get(store_id, {})
            vel_map = (recent_sales_velocity or {}).get(store_id, {})

            for sku in sku_list:
                info = self.sku_info.get(sku)
                if not info:
                    continue
                curr_qty = int(stock_map.get(sku, 0))
                recent_sold = int(vel_map.get(sku, 0))
                rows.append(
                    [
                        s_idx,
                        block_4h,
                        w_code,
                        int(is_weekend),
                        int(is_festival),
                        float(info["popularity_weight"]),
                        int(bool(info["is_rain_rush_item"])),
                        float(info["unit_price_inr"]),
                        cat_codes.get(info["category"], 0),
                    ]
                )
                meta_rows.append(
                    (
                        store_id,
                        store_name,
                        zone,
                        sku,
                        info["name"],
                        info["category"],
                        bool(info["is_rain_rush_item"]),
                        int(info["reorder_threshold"]),
                        int(info["max_stock_per_store"]),
                        curr_qty,
                        recent_sold,
                    )
                )

        if not rows:
            return []

        X = np.array(rows, dtype=float)
        base_preds = np.clip(model.predict(X), 0.5, None)

        restock_items: List[Dict[str, Any]] = []
        rain_rush_active = weather in ("light_rain", "heavy_rain")

        for pred, meta in zip(base_preds, meta_rows):
            (
                store_id,
                store_name,
                zone,
                sku,
                sku_name,
                category,
                is_rain_rush,
                reorder_threshold,
                max_cap,
                curr_qty,
                recent_sold,
            ) = meta

            rain_factor = 2.15 if (rain_rush_active and is_rain_rush) else (1.2 if rain_rush_active else 1.0)
            demand_4h = round(float(pred) * 4.5 * rain_factor + recent_sold * 2.5, 1)
            safety_stock = max(reorder_threshold, int(math.ceil(demand_4h * 0.3)))
            needed = int(math.ceil(demand_4h + safety_stock - curr_qty))

            if needed > 0 or curr_qty <= reorder_threshold:
                suggested_qty = min(max_cap - curr_qty, max(needed, reorder_threshold * 2))
                if suggested_qty <= 0:
                    continue
                urgency = (
                    "CRITICAL"
                    if curr_qty <= 5 or (demand_4h > curr_qty * 1.4)
                    else ("HIGH" if curr_qty <= reorder_threshold else "MEDIUM")
                )
                restock_items.append(
                    {
                        "store_id": store_id,
                        "store_name": store_name,
                        "zone": zone,
                        "sku": sku,
                        "sku_name": sku_name,
                        "category": category,
                        "is_rain_rush_item": is_rain_rush,
                        "current_stock": curr_qty,
                        "recent_velocity_5m": recent_sold,
                        "forecast_demand_4h": demand_4h,
                        "suggested_restock_qty": int(suggested_qty),
                        "urgency": urgency,
                        "urgency_score": round(demand_4h / max(curr_qty, 1), 2),
                    }
                )

        urgency_rank = {"CRITICAL": 0, "HIGH": 1, "MEDIUM": 2}
        restock_items.sort(key=lambda r: (urgency_rank[r["urgency"]], -r["urgency_score"], -r["forecast_demand_4h"]))
        return restock_items[:top_n]
