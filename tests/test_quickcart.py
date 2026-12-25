"""End-to-end verification tests for QuickCart Big Data Quick-Commerce system."""
from __future__ import annotations

import unittest

import pandas as pd
from fastapi.testclient import TestClient

from backend.api.main import app
from backend.config import GOLD_DIR, MODELS_DIR, REFERENCE_DIR, SILVER_DIR


class QuickCartTests(unittest.TestCase):
    def test_01_reference_datasets_exist_and_valid(self) -> None:
        stores = pd.read_parquet(REFERENCE_DIR / "dark_stores.parquet")
        catalogue = pd.read_parquet(REFERENCE_DIR / "product_catalogue.parquet")
        history = pd.read_parquet(REFERENCE_DIR / "order_history_60d.parquet")

        self.assertEqual(len(stores), 20)
        self.assertEqual(len(catalogue), 2000)
        self.assertGreater(len(history), 50000)
        self.assertIn("weather", history.columns)
        self.assertIn("is_festival", history.columns)

    def test_02_ml_artifacts_exist(self) -> None:
        self.assertTrue((MODELS_DIR / "eta_model.joblib").exists())
        self.assertTrue((MODELS_DIR / "demand_forecast_model.joblib").exists())
        self.assertTrue((MODELS_DIR / "basket_rules.json").exists())

    def test_03_api_checkout_reroute_and_rain_rush(self) -> None:
        with TestClient(app) as client:
            r_health = client.get("/api/health")
            self.assertEqual(r_health.status_code, 200)
            self.assertEqual(r_health.json()["status"], "ok")

            r_cat = client.get("/api/catalogue?lat=19.0759&lon=72.9986&limit=10")
            self.assertEqual(r_cat.status_code, 200)
            cat_data = r_cat.json()
            self.assertEqual(cat_data["total_catalogue_skus"], 2000)
            self.assertGreaterEqual(len(cat_data["items"]), 5)

            r_rec = client.post(
                "/api/recommendations/basket",
                json={"cart_skus": ["SKU-0001"], "limit": 4},
            )
            self.assertEqual(r_rec.status_code, 200)
            self.assertGreater(len(r_rec.json()["recommendations"]), 0)

            r_rain = client.post("/api/demo/rain-rush")
            self.assertEqual(r_rain.status_code, 200)
            self.assertEqual(r_rain.json()["weather"], "heavy_rain")

            r_est = client.post(
                "/api/orders/estimate",
                json={
                    "lat": 19.0759,
                    "lon": 72.9986,
                    "items": [{"sku": "SKU-0001", "qty": 1}, {"sku": "SKU-0401", "qty": 1}],
                },
            )
            self.assertEqual(r_est.status_code, 200)
            est = r_est.json()
            self.assertTrue(est["rerouted"])
            self.assertNotEqual(est["store"]["store_id"], "DS-01")
            self.assertGreater(est["predicted_eta_min"], 2.0)

            r_ord = client.post(
                "/api/orders",
                json={
                    "customer_id": "CUST-TEST-1",
                    "customer_name": "Test Customer",
                    "lat": 19.0759,
                    "lon": 72.9986,
                    "items": [{"sku": "SKU-0001", "qty": 1}, {"sku": "SKU-0401", "qty": 1}],
                },
            )
            self.assertEqual(r_ord.status_code, 200)
            order = r_ord.json()["order"]
            self.assertTrue(order["rerouted"])
            self.assertNotEqual(order["rider_id"], "")

            r_ops = client.get("/api/ops/snapshot")
            self.assertEqual(r_ops.status_code, 200)
            ops = r_ops.json()
            self.assertGreaterEqual(ops["pipeline"]["broker"]["num_partitions"], 3)
            self.assertGreater(len(ops["alerts"]), 0)
            self.assertGreater(len(ops["restock_list"]), 0)

            self.assertTrue((SILVER_DIR / "orders_enriched.parquet").exists())
            self.assertTrue((GOLD_DIR / "orders_revenue_hourly.parquet").exists())
            self.assertTrue((GOLD_DIR / "sla_adherence_daily.parquet").exists())
            self.assertTrue((GOLD_DIR / "demand_forecast_4h.parquet").exists())

            r_reset = client.post("/api/demo/reset")
            self.assertEqual(r_reset.status_code, 200)


if __name__ == "__main__":
    unittest.main()
