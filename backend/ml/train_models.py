"""Train QuickCart AI models from 60-day Navi Mumbai order history.

1. Real-time ETA Prediction Model (HistGradientBoostingRegressor -> eta_model.joblib)
2. Batch 4-Hour SKU/Store Demand Forecaster (HistGradientBoostingRegressor -> demand_forecast_model.joblib)
3. Stretch Goal (+5 Bonus): Frequently Bought Together Association Rules (-> basket_rules.json)
"""
from __future__ import annotations

import json
from collections import Counter, defaultdict
from typing import Any, Dict, List

import joblib
import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingRegressor
from sklearn.metrics import mean_absolute_error, r2_score
from sklearn.model_selection import train_test_split

from backend.config import MODELS_DIR, REFERENCE_DIR

WEATHER_MAP = {"clear": 0, "cloudy": 1, "light_rain": 2, "heavy_rain": 3}


def train_eta_model(history_df: pd.DataFrame) -> Dict[str, Any]:
    df = history_df[history_df["status"] == "delivered"].copy()
    df["weather_code"] = df["weather"].map(WEATHER_MAP).fillna(0).astype(int)
    df["is_weekend_int"] = df["is_weekend"].astype(int)
    df["is_festival_int"] = df["is_festival"].astype(int)

    feature_cols = [
        "distance_km",
        "item_count",
        "unique_skus",
        "store_load_pct",
        "free_riders_nearby",
        "hour",
        "is_weekend_int",
        "is_festival_int",
        "weather_code",
    ]
    X = df[feature_cols].to_numpy(dtype=float)
    y = df["delivery_time_min"].to_numpy(dtype=float)

    X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42)
    model = HistGradientBoostingRegressor(
        max_iter=140,
        max_depth=6,
        learning_rate=0.08,
        random_state=42,
    )
    model.fit(X_train, y_train)
    preds = model.predict(X_test)
    mae = float(mean_absolute_error(y_test, preds))
    r2 = float(r2_score(y_test, preds))

    artifact = {
        "model": model,
        "feature_cols": feature_cols,
        "weather_map": WEATHER_MAP,
        "metrics": {"mae_minutes": round(mae, 3), "r2_score": round(r2, 4), "train_rows": len(X_train)},
    }
    joblib.dump(artifact, MODELS_DIR / "eta_model.joblib")
    print(f"  -> Trained ETA model: MAE={mae:.3f} min, R2={r2:.4f} ({len(X_train):,} rows)")
    return artifact["metrics"]


def train_demand_forecast_model(
    history_df: pd.DataFrame,
    stores_df: pd.DataFrame,
    catalogue_df: pd.DataFrame,
) -> Dict[str, Any]:
    df = history_df.copy()
    df["block_4h"] = (df["hour"] // 4) * 4
    df["weather_code"] = df["weather"].map(WEATHER_MAP).fillna(0).astype(int)

    rows = []
    for row in df.itertuples(index=False):
        items = json.loads(row.items_json)
        for it in items:
            rows.append(
                (
                    row.store_id,
                    it["sku"],
                    row.date,
                    row.block_4h,
                    row.weather_code,
                    int(row.is_weekend),
                    int(row.is_festival),
                    int(it["qty"]),
                )
            )
    exp_df = pd.DataFrame(
        rows,
        columns=["store_id", "sku", "date", "block_4h", "weather_code", "is_weekend", "is_festival", "qty"],
    )
    agg = (
        exp_df.groupby(["store_id", "sku", "date", "block_4h", "weather_code", "is_weekend", "is_festival"], as_index=False)[
            "qty"
        ]
        .sum()
        .rename(columns={"qty": "demand_4h"})
    )

    store_idx_map = {sid: idx for idx, sid in enumerate(stores_df["store_id"].tolist())}
    sku_meta = catalogue_df.set_index("sku")[["popularity_weight", "is_rain_rush_item", "unit_price_inr", "category"]]
    cat_codes = {c: idx for idx, c in enumerate(sorted(catalogue_df["category"].unique()))}

    agg["store_idx"] = agg["store_id"].map(store_idx_map).fillna(0).astype(int)
    agg["popularity_weight"] = agg["sku"].map(sku_meta["popularity_weight"]).fillna(1.0).astype(float)
    agg["is_rain_rush"] = agg["sku"].map(sku_meta["is_rain_rush_item"]).fillna(False).astype(int)
    agg["unit_price"] = agg["sku"].map(sku_meta["unit_price_inr"]).fillna(100.0).astype(float)
    agg["category_idx"] = agg["sku"].map(sku_meta["category"]).map(cat_codes).fillna(0).astype(int)

    feature_cols = [
        "store_idx",
        "block_4h",
        "weather_code",
        "is_weekend",
        "is_festival",
        "popularity_weight",
        "is_rain_rush",
        "unit_price",
        "category_idx",
    ]
    X = agg[feature_cols].to_numpy(dtype=float)
    y = agg["demand_4h"].to_numpy(dtype=float)

    X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42)
    model = HistGradientBoostingRegressor(
        max_iter=120,
        max_depth=6,
        learning_rate=0.08,
        random_state=42,
    )
    model.fit(X_train, y_train)
    preds = np.clip(model.predict(X_test), 0.0, None)
    mae = float(mean_absolute_error(y_test, preds))
    r2 = float(r2_score(y_test, preds))

    artifact = {
        "model": model,
        "feature_cols": feature_cols,
        "store_idx_map": store_idx_map,
        "cat_codes": cat_codes,
        "weather_map": WEATHER_MAP,
        "metrics": {"mae_units": round(mae, 3), "r2_score": round(r2, 4), "train_rows": len(X_train)},
    }
    joblib.dump(artifact, MODELS_DIR / "demand_forecast_model.joblib")
    print(f"  -> Trained 4h Demand model: MAE={mae:.3f} units, R2={r2:.4f} ({len(X_train):,} blocks)")
    return artifact["metrics"]


def build_basket_rules(history_df: pd.DataFrame, catalogue_df: pd.DataFrame) -> Dict[str, Any]:
    sku_counts: Counter[str] = Counter()
    pair_counts: Counter[tuple[str, str]] = Counter()
    total_orders = len(history_df)

    for items_raw in history_df["items_json"]:
        skus = sorted({it["sku"] for it in json.loads(items_raw)})
        for s in skus:
            sku_counts[s] += 1
        for i in range(len(skus)):
            for j in range(i + 1, len(skus)):
                pair_counts[(skus[i], skus[j])] += 1

    sku_lookup = catalogue_df.set_index("sku")[["name", "category", "unit_price_inr", "pack_size"]].to_dict("index")
    rules_by_sku: Dict[str, List[Dict[str, Any]]] = defaultdict(list)

    for (a, b), co_count in pair_counts.items():
        if co_count < 12:
            continue
        sup_ab = co_count / total_orders
        sup_a = sku_counts[a] / total_orders
        sup_b = sku_counts[b] / total_orders
        conf_a_b = co_count / sku_counts[a]
        conf_b_a = co_count / sku_counts[b]
        lift = sup_ab / max(sup_a * sup_b, 1e-9)

        if lift < 1.15:
            continue

        if b in sku_lookup:
            rules_by_sku[a].append(
                {
                    "sku": b,
                    "name": sku_lookup[b]["name"],
                    "category": sku_lookup[b]["category"],
                    "unit_price_inr": sku_lookup[b]["unit_price_inr"],
                    "support": round(sup_ab, 5),
                    "confidence": round(conf_a_b, 3),
                    "lift": round(lift, 2),
                    "co_orders": co_count,
                }
            )
        if a in sku_lookup:
            rules_by_sku[b].append(
                {
                    "sku": a,
                    "name": sku_lookup[a]["name"],
                    "category": sku_lookup[a]["category"],
                    "unit_price_inr": sku_lookup[a]["unit_price_inr"],
                    "support": round(sup_ab, 5),
                    "confidence": round(conf_b_a, 3),
                    "lift": round(lift, 2),
                    "co_orders": co_count,
                }
            )

    trimmed: Dict[str, List[Dict[str, Any]]] = {}
    for sku, recs in rules_by_sku.items():
        recs.sort(key=lambda r: (r["confidence"] * r["lift"]), reverse=True)
        trimmed[sku] = recs[:6]

    top_combos = sorted(
        [
            {
                "antecedent": a,
                "consequent": b,
                "antecedent_name": sku_lookup.get(a, {}).get("name", a),
                "consequent_name": sku_lookup.get(b, {}).get("name", b),
                "co_orders": cnt,
            }
            for (a, b), cnt in pair_counts.most_common(20)
        ],
        key=lambda x: x["co_orders"],
        reverse=True,
    )

    payload = {
        "total_orders_mined": total_orders,
        "skus_with_rules": len(trimmed),
        "rules": trimmed,
        "top_combos": top_combos,
    }
    with open(MODELS_DIR / "basket_rules.json", "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)
    print(f"  -> Built Basket Rules for {len(trimmed)} SKUs from {total_orders:,} orders")
    return {"skus_with_rules": len(trimmed), "total_orders_mined": total_orders}


def main() -> None:
    stores_df = pd.read_parquet(REFERENCE_DIR / "dark_stores.parquet")
    catalogue_df = pd.read_parquet(REFERENCE_DIR / "product_catalogue.parquet")
    history_df = pd.read_parquet(REFERENCE_DIR / "order_history_60d.parquet")

    print("Training QuickCart AI models...")
    eta_metrics = train_eta_model(history_df)
    demand_metrics = train_demand_forecast_model(history_df, stores_df, catalogue_df)
    basket_metrics = build_basket_rules(history_df, catalogue_df)

    summary = {
        "eta_model": eta_metrics,
        "demand_forecast_model": demand_metrics,
        "basket_rules": basket_metrics,
    }
    with open(MODELS_DIR / "training_summary.json", "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2)
    print("All AI models trained and saved to", MODELS_DIR)


if __name__ == "__main__":
    main()
