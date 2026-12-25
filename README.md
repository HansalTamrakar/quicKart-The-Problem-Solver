# QuickCart — Real-Time 10-Minute Grocery Delivery Platform (Navi Mumbai)

> **End-to-End Full-Stack Big Data & AI Quick-Commerce System** — Built across **20 Dark Stores** and **2,000 SKUs** in Navi Mumbai, combining **3-partition event streaming**, **stateful stream ETL**, a **Bronze → Silver → Gold Parquet Lakehouse**, **3 trained ML models**, **zero-loss store auto-rerouting**, and a **push-driven React UI** (WebSockets + SSE).

[![Python 3.12](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-WebSockets%20%2B%20SSE-009688?logo=fastapi&logoColor=white)](https://fastapi.tiangolo.com/)
[![React 18](https://img.shields.io/badge/React-18%20%2B%20Vite-61DAFB?logo=react&logoColor=black)](https://react.dev/)
[![Apache Kafka](https://img.shields.io/badge/Streaming-3%2B%20Partitions%20Kafka%20%2F%20Local-231F20?logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![Apache Spark](https://img.shields.io/badge/Lakehouse-Bronze%20%E2%86%92%20Silver%20%E2%86%92%20Gold%20Parquet-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Scikit-Learn](https://img.shields.io/badge/AI%2FML-ETA%20%7C%204h%20Forecast%20%7C%20Basket%20Rules-F7931E?logo=scikitlearn&logoColor=white)](https://scikit-learn.org/)

---

## Executive Summary for Reviewers & Recruiters

QuickCart solves the core operational challenge of **10-minute quick commerce**:
1. **No order is lost to out-of-stock items** — if the customer's nearest dark store lacks even 1 item in the basket, the Order Service atomically checks live stock across all 20 stores and **auto-reroutes** to the nearest store that holds *every* item.
2. **Riders are assigned instantly** — geodesic routing + H3 hexagonal indexing dispatches the nearest free rider and streams live GPS coordinates to the customer.
3. **Stores restock before the evening rush** — a batch ML demand forecaster predicts the next 4 hours of SKU demand per store and updates a prioritized replenishment list as weather and live sales velocity change.
4. **Push, not refresh** — every stock change, alert, rider movement, and order status pushes live to the UI over WebSockets (`/ws/ops`, `/ws/customer`) with automatic SSE fallback (`/api/stream/*`).

### Key Metrics Observed
| Metric | Value | Source |
|---|---|---|
| **Dark Store Network** | **20 stores** across Navi Mumbai (`DS-01`..`DS-20`) | `data/reference/dark_stores.parquet` |
| **Product Catalogue** | **2,000 SKUs** across 10 grocery categories | `data/reference/product_catalogue.parquet` |
| **Historical Training Corpus** | **70,070 orders** over 60 days (weather + festival flags) | `data/reference/order_history_60d.parquet` |
| **Real-Time Checkout ETA Model** | **MAE = 0.242 min**, **R² = 0.9758** (55,992 delivered orders) | `data/models/eta_model.joblib` |
| **Batch 4h Demand Forecaster** | **MAE = 0.516 units** (202,657 store-SKU-4h blocks) | `data/models/demand_forecast_model.joblib` |
| **Basket AI (+5 Bonus Stretch Goal)** | Association rules (`support`, `confidence`, `lift`) across 70,070 orders | `data/models/basket_rules.json` |
| **Automated Test Suite** | **3/3 integration tests passing** in `2.03s` | `tests/test_quickcart.py` |

---

## 1. End-to-End System Architecture (What Does What)

```mermaid
flowchart TB
    subgraph SIM["01 · Event Producers & Simulator"]
        S1["LiveSimulator (Python + Faker)<br/>order_event · inventory_event · rider_location"]
        S2["Customer Storefront Checkout<br/>POST /api/orders"]
    end

    subgraph ING["02 · Partitioned Ingestion (3+ Partitions)"]
        K["PartitionedBroker<br/>crc32(store_id) % 3 → P0 | P1 | P2<br/>(Apache Kafka or Local memory-3p)"]
    end

    subgraph STREAM["03 · Stream ETL & Live State"]
        SE["StreamETL / Spark Structured Streaming<br/>• Atomic live stock counters<br/>• 5-min tumbling order funnel<br/>• LOW_STOCK, REROUTE, SLA alerts"]
        RD["StateStore (Redis / memory-redis-compat)<br/>inv:{store_id} live SKU quantities"]
    end

    subgraph LAKE["04 & 05 · Parquet Lakehouse (Batch ETL)"]
        BR["Bronze Layer<br/>Raw partitioned Parquet<br/>(order_events, inventory_events, rider_locations)"]
        SV["Silver Layer<br/>Deduplicated & H3-enriched<br/>(orders_enriched, inventory_ledger)"]
        GD["Gold Layer<br/>orders_revenue_hourly · sla_adherence_daily<br/>stockout_rate_daily · demand_forecast_4h"]
    end

    subgraph AI["06 · AI / ML Pipeline"]
        M1["Real-Time ETA Model<br/>(Checkout Prediction)"]
        M2["Batch 4h Demand Forecaster<br/>(Prioritized Restock List)"]
        M3["Basket Recommender<br/>(Frequently Bought Together)"]
    end

    subgraph UI["07 · Push Frontend (React + Vite)"]
        API["FastAPI Server<br/>WebSockets (/ws/ops, /ws/customer)<br/>SSE Fallback (/api/stream/*)"]
        FE["Store-Ops Dashboard · Customer App<br/>Navi Mumbai H3 Map · Pipeline Monitor"]
    end

    S1 --> K
    S2 --> K
    K --> SE
    SE <--> RD
    SE --> BR
    BR --> SV --> GD
    GD --> M2
    M1 --> S2
    M3 --> S2
    M2 --> GD
    SE --> API
    GD --> API
    API -->|Live Push| FE
```

### Component Responsibility Matrix

| Stage | Module(s) | What It Does |
|---|---|---|
| **01 Simulator** | [`backend/streaming/simulator.py`](backend/streaming/simulator.py) | Emits live `order_event`, `inventory_event`, and `rider_location` streams using `Faker("en_IN")`, and orchestrates the **7 PM Rain Rush** surge scenario. |
| **02 Ingestion** | [`backend/streaming/broker.py`](backend/streaming/broker.py) | Routes all 3 streams into **3 partitions (`P0`, `P1`, `P2`)** deterministically keyed by `store_id` (`zlib.crc32(key) % 3`), supporting Kafka and zero-Docker `memory-3p`. |
| **03 Stream ETL** | [`backend/streaming/stream_etl.py`](backend/streaming/stream_etl.py), [`spark_stream_etl.py`](backend/streaming/spark_stream_etl.py) | Updates per-store SKU inventory atomically, computes **5-minute tumbling window** order funnels, fires `LOW_STOCK`, `REROUTE`, `SLA_RISK` (`≥ 8.2m`), and `SLA_BREACH` (`> 10m`) alerts, and flushes micro-batches to Bronze Parquet. |
| **04 Order Service** | [`backend/services/order_service.py`](backend/services/order_service.py) | Checks live stock across stores sorted by `haversine_km`, **auto-reroutes** when the nearest store lacks an item, assigns the **nearest free rider**, and animates rider GPS delivery ticks. |
| **05 Batch ETL** | [`backend/batch/batch_etl.py`](backend/batch/batch_etl.py), [`spark_batch_etl.py`](backend/batch/spark_batch_etl.py) | Runs vectorized **Bronze → Silver → Gold** transformations merging 60-day history with live streams into hourly revenue, daily SLA adherence, stock-out rate, and 4-hour forecast Gold Parquet tables. |
| **06 Storage & Spatial** | [`backend/streaming/state_store.py`](backend/streaming/state_store.py), [`backend/h3_utils.py`](backend/h3_utils.py) | Redis hash store (`hincrby`, `hgetall_int`) with in-memory Redis-compatible fallback + H3 resolution-8 spatial hex grid indexing across Navi Mumbai. |
| **07 AI Models** | [`backend/ml/train_models.py`](backend/ml/train_models.py), [`backend/ml/inference.py`](backend/ml/inference.py) | Trains & serves checkout ETA (`HistGradientBoostingRegressor`), 4-hour demand forecasting, and co-occurrence basket rules. |
| **08 Push API & UI** | [`backend/api/main.py`](backend/api/main.py), [`frontend/src/`](frontend/src) | FastAPI REST + WebSocket/SSE push broadcaster feeding the 4-tab React Command Center. |

---

## 2. Visual Tour of the Live Application

### A. Store-Ops Command Center (Normal Operations)
> **What you are seeing:** Real-time operational visibility pushed over `/ws/ops` (`LIVE PUSH • WS`).
> - **Top KPI Strip:** Active live orders (`5`), free vs. busy rider fleet (`115 / 120 free`), active `>10m` SLA breaches (`0`), 60-day Gold SLA adherence (`72.29%`), and alert counter.
> - **Live Dark Store Stock Heatmap:** All **20 Navi Mumbai dark stores** (`DS-01`..`DS-20`) across 5 core categories (`Tea`, `Snacks`, `Bread`, `Dairy`, `Instant`) color-coded by stock health, plus Low/Out SKU counts and available riders per hub.
> - **SLA Timers & 5-Min Tumbling Window Funnel:** Live countdown/elapsed duration vs. ML ETA per order alongside 5-minute store funnel metrics (`placed`, `rerouted`, `delivered`, `revenue`).
> - **AI 4-Hour Demand Forecast & Gold Analytics:** Prioritized replenishment list (`+16` one-click restock dispatch) next to Gold Lakehouse store revenue rankings.

![Store-Ops Command Center](docs/screenshots/01-store-ops-dashboard.png)

---

### B. Demo Story: "The 7 PM Rain Rush" (Live System Response)
Clicking **`Trigger 7 PM Rain Rush`** executes a 5-stage live demonstration:

```mermaid
flowchart LR
    A["1 · Demand Surge<br/>7 PM Heavy Rain hits;<br/>Tea, Snacks & Bread<br/>orders double"] --> B["2 · Inventory Pressure<br/>Vashi (DS-01) & Nerul (DS-02)<br/>stock drains to 0–3 units"]
    B --> C["3 · Alerts Fire<br/>LOW_STOCK, SLA_RISK (9.2m)<br/>& SLA_BREACH (10.6m)<br/>pushed live via WS"]
    C --> D["4 · Zero-Loss Reroute<br/>New Vashi orders route<br/>automatically to Sanpada (DS-06)<br/>or nearby stocked hubs"]
    D --> E["5 · Restock List Grows<br/>4h ML forecast escalates<br/>Tea/Snacks/Bread to<br/>CRITICAL (+96 / +84 units)"]
```

> **What changed on screen immediately after clicking the button:**
> - **Rain Rush Banner & Weather State** switched to `Heavy Rain (7 PM)`.
> - **Stock Heatmap:** `DS-01` (Vashi) & `DS-02` (Nerul) dropped to `1L / 2O` (red out-of-stock alert badges).
> - **Real-Time Alert Stream:** `SLA_BREACH` (`10.6m > 10m` at `DS-02`), `SLA_RISK` (`9.2m` at `DS-01`), and `LOW_STOCK` critical alerts pushed instantaneously (`20` active alerts).
> - **AI 4-Hour Restock List:** Forecasted 4h demand jumped (`150.7` units for Chips, `144.8` for Chai, `138.4` for Whole Wheat Bread) with **CRITICAL** urgency and updated replenishment quantities (`+96`, `+84`, `+70`).

![7 PM Rain Rush Store-Ops Response](docs/screenshots/02-rain-rush-ops.png)

---

### C. Customer Storefront: Auto-Rerouting, Basket AI & Live Tracking
> **What you are seeing:** A customer ordering from **Vashi Sector 17 (`DS-01`)** during the 7 PM Rain Rush when Vashi is out of stock on Tea & Bread:
> - **In-Stock Transparency:** Items drained at Vashi automatically show **`Nearby Store Stock`** badges so no customer is blocked by a local stockout.
> - **Smart Auto-Reroute (Top-Right Tracker):** Order `QC-7EF28D2` detected `Vashi Sector 17 Hub` was out of stock, **auto-rerouted to `Sanpada Sector 4 (DS-06)`**, and assigned rider **`Azaan Kalita (RDR-035)`** with live GPS coordinates (`19.0637, 73.0112`).
> - **Frequently Bought Together (+5 Bonus Stretch Goal):** Adding `Wagh Bakri Assam Gold Tea` triggered co-occurrence rules mined from 70,070 orders — recommending `Balaji Aloo Bhujia` (`Lift 17.08x`, `94% conf`) and `Provilac Taaza Toned Milk` (`Lift 9.42x`, `94% conf`).
> - **Real-Time ML Checkout ETA:** Shows **`AI Delivery Estimate: 4.1 mins`** (`SLA ≤ 10m`) before placing the order.

![Customer App Auto-Reroute and Basket AI](docs/screenshots/03-customer-app-reroute.png)

---

### D. Navi Mumbai H3 Hex Mesh & Live Fleet Map
> **What you are seeing:** Interactive SVG spatial map of Navi Mumbai (`18.955°N–19.175°N`, `72.985°E–73.145°E`) overlaid on an H3 hexagonal grid:
> - **Green Rings:** Healthy dark stores across Seawoods, Sanpada, Kharghar, Belapur, Airoli, Panvel, Ulwe, and Taloja.
> - **Red Rings:** Drained/low-stock dark stores (`DS-01 Vashi` and `DS-02 Nerul` during Rain Rush).
> - **Blue / Rose Dots & Dashed Arcs:** Free riders patrolling near hubs and busy riders actively traversing store-to-customer routes.

![Navi Mumbai H3 Geo Map](docs/screenshots/04-navi-mumbai-map.png)

---

### E. Big Data Pipeline Telemetry Monitor
> **What you are seeing:** Live engineering telemetry across all 7 pipeline stages:
> - **3-Partition Ingestion (`memory-3p` / Kafka):** Live event counts balanced across `Partition 0`, `Partition 1`, and `Partition 2` for `order_event`, `inventory_event`, and `rider_location`.
> - **Bronze → Silver → Gold Lakehouse:** Tracks live Bronze micro-batches (`341` events), merged Silver orders (`71,277`), and materialized Gold Parquet tables (`orders_revenue_hourly`: `19,988` rows, `sla_adherence_daily`: `1,220` rows, `stockout_rate_daily`: `20` rows, `demand_forecast_4h`: `80` targets).
> - **AI Model Cards:** Live metrics for Real-Time ETA (`MAE 0.242 min`, `R² = 0.9758`), Batch 4h Demand (`MAE 0.516 units`), Basket Rules (`21` anchor SKUs), and `WS + SSE` push transport.

![Big Data Pipeline Monitor](docs/screenshots/05-big-data-pipeline.png)

---

## 3. How Zero-Loss Order Routing Works

```mermaid
sequenceDiagram
    autonumber
    participant C as Customer App
    participant API as FastAPI (/api/orders)
    participant OS as OrderService
    participant AI as QuickCartAI (ETA Model)
    participant ST as StateStore (Redis / Memory)
    participant BR as PartitionedBroker (3P)

    C->>API: POST /api/orders (lat, lon, items)
    API->>OS: place_order(...)
    OS->>ST: Check inv:{DS-01} (nearest store)
    alt Nearest store missing >= 1 SKU
        OS->>ST: Scan nearby stores sorted by distance
        ST-->>OS: DS-06 (Sanpada) holds 100% of basket
        Note over OS: Mark rerouted=True, preferred_store=DS-01
    end
    OS->>AI: predict_eta(dist, items, load, riders, weather, hour)
    AI-->>OS: predicted_eta_min (e.g. 6.4 min)
    OS->>OS: _nearest_free_rider(store) -> assign RDR-XXX
    OS->>BR: Publish inventory_event (reason="sale", -qty) [P0..P2]
    OS->>BR: Publish order_event (status="placed") [P0..P2]
    BR-->>C: Push Live Order Tracking + Rider GPS via WS/SSE
```

---

## 4. Lakehouse Architecture (Bronze → Silver → Gold)

```mermaid
flowchart LR
    subgraph B["Bronze (Raw Append-Only Parquet)"]
        B1["bronze/order_events/date=YYYY-MM-DD/part-*.parquet"]
        B2["bronze/inventory_events/date=YYYY-MM-DD/part-*.parquet"]
        B3["bronze/rider_locations/date=YYYY-MM-DD/part-*.parquet"]
    end

    subgraph S["Silver (Cleansed & Deduplicated)"]
        S1["silver/orders_enriched.parquet<br/>• 60d history + live stream<br/>• Deduplicated by order_id<br/>• H3 index & sla_met computed"]
        S2["silver/inventory_ledger.parquet<br/>• Deduplicated by event_id<br/>• is_stockout flagged"]
    end

    subgraph G["Gold (Business Aggregates & ML Targets)"]
        G1["gold/orders_revenue_hourly.parquet<br/>Orders, deliveries, reroutes & revenue/store/hour"]
        G2["gold/sla_adherence_daily.parquet<br/>SLA % (<=10m), avg & p95 delivery time"]
        G3["gold/stockout_rate_daily.parquet<br/>Zero-stock rate % per store"]
        G4["gold/demand_forecast_4h.parquet<br/>AI 4h demand & restock urgency list"]
    end

    B1 --> S1
    B2 --> S2
    S1 --> G1 & G2
    S2 --> G3
    G1 & G3 --> G4
```

---

## 5. API & Push Stream Reference

| Protocol | Endpoint | Purpose |
|---|---|---|
| `WS` | `/ws/ops` | Pushes live `ops_snapshot` (~1.5s) and instant `alert` / `order_event` / `inventory_update` events to Store-Ops |
| `WS` | `/ws/customer` | Pushes `customer_pulse` (weather, active order & rider GPS tracking) to Customer App |
| `SSE` | `/api/stream/ops`, `/api/stream/customer` | Automatic Server-Sent Events push fallback if WebSocket is unavailable |
| `GET` | `/api/health` | Returns broker mode (`kafka` / `memory-3p`), state backend (`redis` / `memory-redis-compat`), and weather |
| `GET` | `/api/stores` | Returns all 20 Navi Mumbai dark stores with live category stock health & rider counts |
| `GET` | `/api/catalogue` | Searchable 2,000-SKU catalogue enriched with nearest-store & backup-store stock |
| `POST` | `/api/recommendations/basket` | **+5 Bonus:** Returns Frequently Bought Together items (`confidence`, `lift`, `co_orders`) |
| `POST` | `/api/orders/estimate` | Returns AI checkout ETA, distance, and auto-reroute preview before checkout |
| `POST` | `/api/orders` | Atomically reserves stock, routes/reroutes store, assigns nearest free rider, and emits Kafka events |
| `GET` | `/api/orders/{order_id}` | Fetches live tracking details for an active or completed order |
| `GET` | `/api/ops/snapshot` | Full Store-Ops snapshot (heatmap, active SLA timers, alerts, 5m funnel, restock list, Gold tables) |
| `POST` | `/api/ops/restock` | Dispatches replenishment (`+qty`) for a store/SKU and refreshes the 4h forecast |
| `POST` | `/api/ops/batch-etl` | Triggers an immediate Bronze → Silver → Gold Parquet refresh |
| `POST` | `/api/demo/rain-rush` | Activates **"The 7 PM Rain Rush"** demo scenario |
| `POST` | `/api/demo/reset` | Restores clear weather and replenishes all 20 dark stores |

---

## 6. Repository Structure

```text
quickcart/
├── docker-compose.yml              # Full Kafka (3P) + Redis + Spark + Backend + Frontend stack
├── Dockerfile.backend              # Backend container image
├── requirements.txt                # Python dependencies
├── start_local.ps1                 # One-click Windows local runner (zero Docker required)
├── backend/
│   ├── config.py                   # Paths, SLA thresholds, broker/state modes
│   ├── h3_utils.py                 # H3 res-8 indexing & haversine distance utilities
│   ├── data_gen/
│   │   └── generate_reference.py   # 20 Navi Mumbai stores, 2,000 SKUs, 60d order history
│   ├── ml/
│   │   ├── train_models.py         # Trains ETA, 4h demand forecast & basket association models
│   │   └── inference.py            # Real-time ETA, restock list & basket recommendation engine
│   ├── streaming/
│   │   ├── broker.py               # 3-partition event bus (Kafka + memory-3p)
│   │   ├── state_store.py          # Operational state store (Redis + memory-redis-compat)
│   │   ├── simulator.py            # Faker stream simulator + 7 PM Rain Rush trigger
│   │   ├── stream_etl.py           # 5-min tumbling windows, alerts & Bronze sink
│   │   └── spark_stream_etl.py     # PySpark Structured Streaming job
│   ├── batch/
│   │   ├── batch_etl.py            # Vectorized Bronze -> Silver -> Gold Parquet ETL
│   │   └── spark_batch_etl.py      # PySpark Bronze -> Silver -> Gold job
│   ├── services/
│   │   ├── order_service.py        # Zero-loss stock routing, auto-rerouting & rider dispatch
│   │   └── engine.py               # Lifecycle orchestrator & WebSocket/SSE broadcaster
│   └── api/
│       └── main.py                 # FastAPI REST, WS, SSE & static UI server
├── frontend/
│   ├── package.json                # React 18, Vite 5, lucide-react
│   ├── vite.config.js              # Dev proxy for /api & /ws
│   └── src/
│       ├── App.jsx                 # Push connection manager & 7 PM Rain Rush demo bar
│       └── components/
│           ├── StoreOpsDashboard.jsx
│           ├── CustomerApp.jsx
│           ├── NaviMumbaiMap.jsx
│           └── PipelineMonitor.jsx
├── docs/
│   ├── WORKING_DOCUMENTATION.md    # Deep-dive technical walkthrough
│   ├── OVERALL_PROJECT_REPORT.md   # Implementation inventory & verification report
│   └── screenshots/                # Live UI screenshots captured from running system
└── tests/
    └── test_quickcart.py           # End-to-end integration test suite
```

---

## 7. Quick Start

### Option 1: Local Mode on Windows (Zero Docker Required)
QuickCart runs natively on Python 3.12 + Node.js 20 using the built-in 3-partition broker (`memory-3p`), Redis-compatible store (`memory-redis-compat`), and Parquet lakehouse:

```powershell
# 1. Install Python dependencies (if not already installed)
pip install -r requirements.txt

# 2. One-click startup (auto-generates data, trains ML models, starts FastAPI :8000 + Vite :5173)
.\start_local.ps1
```
Open **`http://localhost:5173`** (or **`http://localhost:8000`** if serving the built `frontend/dist` bundle) and click **Trigger 7 PM Rain Rush** in the top bar.

### Option 2: Full Containerized Cluster (Kafka 3-Partition + Redis + Spark)
```bash
docker compose up --build
```
- **Frontend:** `http://localhost:5173`
- **Backend API / WebSockets:** `http://localhost:8000`
- **Spark Master UI:** `http://localhost:8080`

### Running Tests
```powershell
python -m unittest discover -s tests -v
```
All 3 end-to-end integration tests (reference data validation, ML model artifacts, 7 PM Rain Rush stock drain, automatic store rerouting, rider assignment, alerts, and Bronze → Silver → Gold Parquet generation) pass in **`2.03s`**.
