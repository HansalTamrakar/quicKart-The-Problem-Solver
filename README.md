# QuickCart — 10-Minute Grocery Delivery (Navi Mumbai)

An end-to-end, live quick-commerce Big Data platform built for **PS3: QuickCart** across 20 dark stores in Navi Mumbai.

## Architecture (7-Stage Pipeline)

| Stage | Component | Implementation |
|---|---|---|
| **01 Simulator** | `backend/streaming/simulator.py` | Python + Faker live generator for `order_event`, `inventory_event`, and `rider_location` + **7 PM Rain Rush** scenario |
| **02 Ingestion** | `backend/streaming/broker.py` | 3+ partition Kafka Event Bus (`order_event`, `inventory_event`, `rider_location` keyed by `store_id` across `P0, P1, P2`) with built-in 3-partition broker fallback for standalone runs |
| **03 Stream ETL** | `backend/streaming/stream_etl.py` & `spark_stream_etl.py` | Live stock per store/SKU, 5-minute tumbling window order funnel, low-stock & >10-min SLA breach alerts, Bronze Parquet micro-batch writer |
| **04 Batch ETL** | `backend/batch/batch_etl.py` & `spark_batch_etl.py` | Bronze → Silver → Gold Parquet pipeline (`orders_revenue_hourly`, `stockout_rate_daily`, `sla_adherence_daily`, `demand_forecast_4h`) |
| **05 Storage** | `backend/streaming/state_store.py` & `data/lakehouse/` | Redis operational state (`HSET`/`HINCRBY` with in-process Redis-compatible fallback) + Parquet Lakehouse |
| **06 AI** | `backend/ml/train_models.py` & `inference.py` | Real-time ML ETA model at checkout, Batch 4-hour SKU/store demand forecaster (Restock List), and **Stretch Goal (+5 Bonus)** Frequently Bought Together basket rules |
| **07 Frontend** | `frontend/src/` | React + Vite **Push-driven** UI (WebSocket + SSE fallback): Store-Ops Command Center, Customer App, Navi Mumbai H3 Geo Map, and Pipeline Monitor |

## Quick Start (Local Windows / Zero-Docker Mode)

```powershell
.\start_local.ps1
```

Then open `http://localhost:5173` (or `http://localhost:8000` when `frontend/dist` is built) and click **Trigger 7 PM Rain Rush** in the top bar.

Or run the full containerized Big Data stack (**Kafka 3-partition + Redis + Spark Master/Worker + Backend + Frontend**):

```bash
docker compose up --build
```
