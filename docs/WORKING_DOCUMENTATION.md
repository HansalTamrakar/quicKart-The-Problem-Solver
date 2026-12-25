# QuickCart — Complete Architecture & Working Documentation

**QuickCart** is an end-to-end, real-time quick-commerce Big Data platform delivering groceries in **10 minutes** across **20 dark stores in Navi Mumbai**. It combines event streaming, stateful stream processing, a Bronze → Silver → Gold Parquet lakehouse, machine learning models (real-time ETA, 4-hour batch demand forecasting, and market-basket association rules), and a push-driven React UI.

---

## 1. End-to-End Data & Control Flow

```text
  [1] Reference Data & AI Training (Offline / Boot)
      generate_reference.py ──▶ dark_stores.parquet (20 stores)
                            ──▶ product_catalogue.parquet (2,000 SKUs)
                            ──▶ order_history_60d.parquet (70,070 orders)
      train_models.py       ──▶ eta_model.joblib | demand_forecast_model.joblib | basket_rules.json

  [2] Live Event Generation (Simulator & Customer App)
      LiveSimulator / CustomerApp
          ├──▶ order_event      ──┐
          ├──▶ inventory_event  ──┼──▶ PartitionedBroker (3 partitions: P0, P1, P2 keyed by store_id)
          └──▶ rider_location   ──┘

  [3] Stream ETL & Live Operational State
      StreamETL
          ├──▶ StateStore (Redis / memory-redis-compat): inv:{store_id} atomic stock counters
          ├──▶ 5-Minute Tumbling Window Order Funnel (placed, rerouted, delivered, cancelled, revenue)
          ├──▶ Real-Time Alerts (LOW_STOCK, SLA_RISK >= 8.2m, SLA_BREACH > 10.0m, REROUTE)
          ├──▶ Bronze Parquet Sink (data/lakehouse/bronze/{order_events,inventory_events,rider_locations})
          └──▶ Push Broadcaster ──▶ WebSockets (/ws/ops, /ws/customer) & SSE (/api/stream/*)

  [4] Batch ETL (Lakehouse Bronze → Silver → Gold)
      run_batch_etl()
          ├──▶ Silver: orders_enriched.parquet, inventory_ledger.parquet
          └──▶ Gold:   orders_revenue_hourly.parquet, sla_adherence_daily.parquet,
                       stockout_rate_daily.parquet, demand_forecast_4h.parquet (Restock List)

  [5] React Push Frontend (No Polling)
      Store-Ops Dashboard | Customer App | Navi Mumbai H3 Map | Big Data Pipeline Monitor
```

---

## 2. Stage-by-Stage Working Details

### Stage 1: Reference Data & Spatial Indexing
- **Module**: `backend/data_gen/generate_reference.py`, `backend/h3_utils.py`
- **20 Navi Mumbai Dark Stores** (`NAVI_MUMBAI_STORES`): Covers Vashi (`DS-01`), Nerul (`DS-02`), Seawoods (`DS-03`), Kharghar (`DS-04`, `DS-20`), Belapur (`DS-05`), Sanpada (`DS-06`), Juinagar (`DS-07`), Kopar Khairane (`DS-08`), Ghansoli (`DS-09`), Airoli (`DS-10`), Turbhe (`DS-11`), Rabale (`DS-12`), Mahape (`DS-13`), Kamothe (`DS-14`), Kalamboli (`DS-15`), New Panvel (`DS-16`), Ulwe (`DS-17`), Palm Beach (`DS-18`), and Taloja (`DS-19`).
- **2,000-SKU Catalogue**: 10 categories (`Tea & Coffee`, `Snacks & Namkeen`, `Bread & Bakery`, `Dairy & Eggs`, `Fruits & Vegetables`, `Staples & Grains`, `Beverages`, `Instant & Frozen`, `Personal Care`, `Household & Cleaning`) with `unit_price_inr`, `reorder_threshold`, `max_stock_per_store`, and `is_rain_rush_item`.
- **60-Day Order History (`70,070` orders)**: Simulates morning (`8–10h`) and evening (`17–21h`) peaks, weather regimes (`clear`, `cloudy`, `light_rain`, `heavy_rain`), festival flags (`is_festival`, `festival_name`), delivery durations, and injected `ANCHOR_BASKETS` for co-occurrence mining.
- **H3 Spatial Indexing (`latlng_to_h3`)**: Maps any `(lat, lon)` at resolution `8` (`H3_RESOLUTION = 8`) using `h3` when installed or a deterministic axial-hex fallback, paired with `haversine_km` for distance and routing.

### Stage 2: Simulator & 3-Partition Ingestion
- **Simulator** (`backend/streaming/simulator.py`):
  - Runs in a background daemon thread (`quickcart-simulator`), emitting `order_event`, `inventory_event`, and `rider_location` pings every `2.2s` (`1.3s` during Rain Rush).
  - Advances busy riders from store coordinates to customer coordinates each tick (`OrderService.advance_riders_tick`) and emits `delivered` events upon arrival.
- **3-Partition Broker** (`backend/streaming/broker.py` — `PartitionedBroker`):
  - Publishes to `order_event`, `inventory_event`, and `rider_location` across `KAFKA_PARTITIONS = 3` partitions (`0, 1, 2`).
  - Deterministic partitioning via `zlib.crc32(key) % num_partitions` keyed by `store_id` so all events for a dark store stay ordered within one partition.
  - Supports Apache Kafka (`QUICKCART_BROKER=kafka`) and automatic local 3-partition fallback (`memory-3p`).

### Stage 3: Stream ETL & Alerting
- **Module**: `backend/streaming/stream_etl.py` (`StreamETL`) & `backend/streaming/spark_stream_etl.py`
- **Live Stock Tracking**: Subscribes to `inventory_event` and executes atomic `StateStore.hincrby(f"inv:{store_id}", sku, qty_change)`.
- **5-Minute Tumbling Window Order Funnel**: Groups `order_event` by `(HH:MM 5-min bucket, store_id)` tracking `placed`, `rerouted`, `delivered`, `cancelled`, `sla_breached`, `revenue_inr`, and `completion_pct`.
- **Alert Generation** (deduplicated per key over a 20-second cooldown):
  - `LOW_STOCK`: Fires when post-event stock drops to `<= reorder_threshold` (`CRITICAL` at `<= 3`, `WARNING` otherwise).
  - `REROUTE`: Fires when an order is routed away from the customer's nearest store because of an out-of-stock item.
  - `SLA_RISK`: Fires in `check_sla_breaches()` when an active non-delivered order reaches `>= 8.2` minutes.
  - `SLA_BREACH`: Fires when an active non-delivered order exceeds `SLA_MINUTES = 10.0` minutes.
- **Bronze Sink**: Buffers streaming records and flushes partitioned Parquet files (`part-*.parquet`) into `data/lakehouse/bronze/{order_events,inventory_events,rider_locations}/date=YYYY-MM-DD/`.

### Stage 4: Order Routing, Auto-Rerouting & Rider Assignment
- **Module**: `backend/services/order_service.py` (`OrderService`)
- **Zero-Loss Stock Check & Rerouting (`find_eligible_store_and_eta`)**:
  1. Sorts all 20 dark stores by `haversine_km(customer_lat, customer_lon, store_lat, store_lon)`.
  2. Inspects live `inv:{store_id}` in `StateStore` to verify the store holds **every** requested SKU in sufficient quantity (`inv[sku] >= req_qty`).
  3. If the nearest store (`preferred_store`) is missing any item, automatically selects the next nearest eligible store (`rerouted = True`) and records `missing_in_preferred`.
- **Nearest Free Rider Assignment (`_nearest_free_rider`)**:
  - Selects from `120+` simulated riders (`status == "free"`), prioritizing same-store riders first and then shortest geodesic distance to the fulfilling dark store.
- **Atomic Reservation (`place_order`)**:
  - Emits one `inventory_event` (`reason="sale"`, `qty_change=-qty`) per line item and one `order_event` (`status="placed"`) to `PartitionedBroker`.

### Stage 5: Batch ETL (Bronze → Silver → Gold Parquet Lakehouse)
- **Module**: `backend/batch/batch_etl.py` (`run_batch_etl`) & `backend/batch/spark_batch_etl.py`
- **Orchestration**: Runs at startup, every 15 seconds via `QuickCartEngine._maintenance_loop`, and on demand via `POST /api/ops/batch-etl` or `POST /api/demo/rain-rush`. Uses vectorized Pandas/PyArrow operations with a cached historical baseline (`_HIST_CACHE`).
- **Silver Layer** (`data/lakehouse/silver/`):
  - `orders_enriched.parquet`: Merges 60-day history with live Bronze `order_events`, deduplicates by `order_id` (`keep="last"`), and enriches with `store_name`, `zone`, and `sla_met`.
  - `inventory_ledger.parquet`: Deduplicates Bronze `inventory_events` by `event_id` and flags `is_stockout = post_qty <= 0`.
- **Gold Layer** (`data/lakehouse/gold/`):
  - `orders_revenue_hourly.parquet`: Daily/hourly orders, deliveries, cancellations, reroutes, and revenue per store.
  - `sla_adherence_daily.parquet`: Daily delivered count, SLA-met count, SLA adherence `%`, mean delivery time, and `p95` delivery time per store.
  - `stockout_rate_daily.parquet`: Daily stockout event count and rate `%` per store.
  - `demand_forecast_4h.parquet`: Prioritized 4-hour SKU/store replenishment table from `QuickCartAI.generate_restock_list()`.

### Stage 6: AI Models in the Pipeline
- **Training** (`backend/ml/train_models.py`), **Inference** (`backend/ml/inference.py`):
  1. **Real-Time Checkout ETA (`eta_model.joblib`)**:
     - `HistGradientBoostingRegressor` trained on `distance_km`, `item_count`, `unique_skus`, `store_load_pct`, `free_riders_nearby`, `hour`, `is_weekend_int`, `is_festival_int`, and `weather_code`.
     - Called live by `OrderService.find_eligible_store_and_eta` during checkout (`POST /api/orders/estimate`).
  2. **Batch 4-Hour Demand Forecast (`demand_forecast_model.joblib`)**:
     - `HistGradientBoostingRegressor` predicting 4-hour unit demand per `(store_id, sku)` block; combined with live 5-minute sales velocity (`_sales_velocity_5m`) and rain-rush multipliers (`2.15x` during rain for `is_rain_rush_item`) to compute `suggested_restock_qty` and urgency (`CRITICAL`, `HIGH`, `MEDIUM`).
  3. **Stretch Goal (+5 Bonus): Frequently Bought Together (`basket_rules.json`)**:
     - Co-occurrence association mining (`support`, `confidence`, `lift >= 1.15`) over the 60-day history; served at `POST /api/recommendations/basket` whenever the customer's cart changes.

### Stage 7: Push Backend & React UI
- **API & Push Server** (`backend/api/main.py`):
  - **WebSockets**: `/ws/ops` and `/ws/customer` push `ops_snapshot`, `alert`, `order_event`, `inventory_update`, and `customer_pulse`.
  - **SSE Fallback**: `/api/stream/ops` and `/api/stream/customer` provide Server-Sent Events push if a WebSocket connection cannot be established.
  - **REST Endpoints**:
    - `GET /api/health` — broker/state backend status and current weather scenario
    - `GET /api/stores` — 20-store live heatmap & rider counts
    - `GET /api/catalogue` — searchable 2,000-SKU catalogue with nearest-store & backup-store stock
    - `POST /api/recommendations/basket` — Frequently Bought Together recommendations
    - `POST /api/orders/estimate` — ML checkout ETA & auto-reroute preview
    - `POST /api/orders` & `GET /api/orders/{order_id}` — order placement and live tracking
    - `GET /api/ops/snapshot` — full Store-Ops state
    - `POST /api/ops/restock` — dispatch replenishment (`+qty`) for a store/SKU
    - `POST /api/ops/batch-etl` — trigger Bronze → Silver → Gold + 4h forecast refresh
    - `POST /api/demo/rain-rush` & `POST /api/demo/reset` — trigger/reset the 7 PM Rain Rush demo

---

## 3. Walkthrough: "The 7 PM Rain Rush" Demo

Clicking **Trigger 7 PM Rain Rush** (`POST /api/demo/rain-rush`) executes the 5-step demonstration story:
1. **Demand Surge**: `LiveSimulator.trigger_rain_rush()` sets `weather = "heavy_rain"` and `sim_hour = 19`, increasing simulator frequency and biasing 72% of simulated orders toward `RAIN_RUSH_HERO_SKUS` (Tea, Snacks, Bread).
2. **Inventory Pressure**: Drains hero Tea/Snacks/Bread SKUs (`SKU-0001`, `SKU-0002`, `SKU-0161`, `SKU-0401`, etc.) in `DS-01` (Vashi Sector 17) and `DS-02` (Nerul West) via `inventory_event` sales.
3. **Alerts Fire**: `StreamETL` immediately pushes `LOW_STOCK` alerts and `OrderService.seed_sla_risk_orders()` seeds aging orders (`9.2m` and `10.6m`) that trigger `SLA_RISK` and `SLA_BREACH` alerts over `/ws/ops`.
4. **Orders Reroute**: Any new order near Vashi or Nerul containing drained items is automatically routed by `OrderService` to nearby stocked dark stores (e.g., `DS-06` Sanpada or `DS-03` Seawoods), firing `REROUTE` alerts and showing the reroute badge on both the Customer App and Store-Ops dashboard.
5. **Restock List Grows**: `refresh_batch_etl()` recomputes the 4-hour ML demand forecast under `heavy_rain`, elevating Tea, Snacks, and Bread replenishment rows for `DS-01` and `DS-02` to `CRITICAL` in the Restock List.
