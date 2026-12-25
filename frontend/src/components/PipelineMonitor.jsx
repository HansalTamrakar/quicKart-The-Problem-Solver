import React from "react";
import { Cpu, Database, Layers, Radio, Server } from "lucide-react";

export default function PipelineMonitor({ snapshot, onRunBatchEtl }) {
  const pipe = snapshot?.pipeline || {};
  const broker = pipe.broker || {};
  const topics = broker.topics || {};
  const bronze = pipe.bronze_written || {};
  const batch = pipe.batch_etl || {};
  const ml = pipe.ml_models || {};

  return (
    <div className="grid-equal">
      <div className="card">
        <div className="card-header">
          <div className="card-title">
            <Radio size={18} color="#10b981" />
            01–03: Simulator, Kafka (3+ Partitions) &amp; Stream ETL
          </div>
          <span className="badge badge-ok">{broker.backend || "memory-3p"}</span>
        </div>
        <div style={{ fontSize: "0.82rem", color: "#cbd5e1", marginBottom: 12 }}>
          Partitions configured: <strong>{broker.num_partitions || 3}</strong> (keyed by{" "}
          <code>store_id</code>) • Operational State Backend:{" "}
          <span className="badge badge-info">{pipe.state_backend || "redis-compat"}</span>
        </div>
        <table>
          <thead>
            <tr>
              <th>Topic Stream</th>
              <th>Total Events</th>
              <th>Partition 0</th>
              <th>Partition 1</th>
              <th>Partition 2</th>
            </tr>
          </thead>
          <tbody>
            {Object.entries(topics).map(([topic, info]) => (
              <tr key={topic}>
                <td>
                  <code>{topic}</code>
                </td>
                <td style={{ fontWeight: 700 }}>{info.total_messages}</td>
                <td>{info.partitions?.[0] ?? 0}</td>
                <td>{info.partitions?.[1] ?? 0}</td>
                <td>{info.partitions?.[2] ?? 0}</td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>

      <div className="card">
        <div className="card-header">
          <div className="card-title">
            <Database size={18} color="#38bdf8" />
            04–05: Lakehouse Bronze → Silver → Gold (Parquet)
          </div>
          <button className="btn btn-outline btn-sm" onClick={onRunBatchEtl}>
            Run Batch ETL
          </button>
        </div>
        <div className="grid-kpi" style={{ gridTemplateColumns: "1fr 1fr", marginBottom: 10 }}>
          <div className="kpi-card">
            <div className="kpi-label">Bronze Live Micro-Batches</div>
            <div className="kpi-value" style={{ fontSize: "1.2rem" }}>
              {(bronze.orders || 0) + (bronze.inventory || 0) + (bronze.riders || 0)}
            </div>
            <div className="kpi-sub">
              Orders: {bronze.orders || 0} • Inv: {bronze.inventory || 0} • Riders:{" "}
              {bronze.riders || 0}
            </div>
          </div>
          <div className="kpi-card">
            <div className="kpi-label">Silver Enriched Orders</div>
            <div className="kpi-value" style={{ fontSize: "1.2rem" }}>
              {(batch.silver_orders_total || 0).toLocaleString()}
            </div>
            <div className="kpi-sub">60d History + Live Stream merged</div>
          </div>
        </div>
        <div style={{ fontSize: "0.78rem", color: "#94a3b8", lineHeight: 1.7 }}>
          <div>
            <Layers size={14} style={{ verticalAlign: "middle", marginRight: 6 }} />
            <code>gold/orders_revenue_hourly.parquet</code>:{" "}
            <strong>{batch.gold_orders_revenue_rows || 0}</strong> rows
          </div>
          <div>
            <Layers size={14} style={{ verticalAlign: "middle", marginRight: 6 }} />
            <code>gold/sla_adherence_daily.parquet</code>:{" "}
            <strong>{batch.gold_sla_daily_rows || 0}</strong> rows
          </div>
          <div>
            <Layers size={14} style={{ verticalAlign: "middle", marginRight: 6 }} />
            <code>gold/stockout_rate_daily.parquet</code>:{" "}
            <strong>{batch.gold_stockout_rows || 0}</strong> rows
          </div>
          <div>
            <Layers size={14} style={{ verticalAlign: "middle", marginRight: 6 }} />
            <code>gold/demand_forecast_4h.parquet</code>:{" "}
            <strong>{batch.gold_restock_rows || 0}</strong> restock targets
          </div>
        </div>
      </div>

      <div className="card" style={{ gridColumn: "1 / -1" }}>
        <div className="card-header">
          <div className="card-title">
            <Cpu size={18} color="#a78bfa" />
            06: AI Models in Pipeline (Real-Time ETA, Batch 4h Forecast, Basket Rules)
          </div>
          <span className="badge badge-purple">Trained on 60d Order History</span>
        </div>
        <div className="grid-kpi" style={{ marginBottom: 0 }}>
          <div className="kpi-card">
            <div className="kpi-label">Real-Time ETA Model</div>
            <div className="kpi-value" style={{ fontSize: "1.25rem", color: "#34d399" }}>
              MAE {ml.eta_model?.mae_minutes ?? "—"} min
            </div>
            <div className="kpi-sub">
              R² = {ml.eta_model?.r2_score ?? "—"} • {ml.eta_model?.train_rows?.toLocaleString()}{" "}
              rows
            </div>
          </div>
          <div className="kpi-card">
            <div className="kpi-label">Batch 4-Hour Demand Forecast</div>
            <div className="kpi-value" style={{ fontSize: "1.25rem", color: "#38bdf8" }}>
              MAE {ml.demand_forecast_model?.mae_units ?? "—"} units
            </div>
            <div className="kpi-sub">
              {ml.demand_forecast_model?.train_rows?.toLocaleString()} store-SKU-4h blocks
            </div>
          </div>
          <div className="kpi-card">
            <div className="kpi-label">Basket Recommender (+5 Bonus)</div>
            <div className="kpi-value" style={{ fontSize: "1.25rem", color: "#c4b5fd" }}>
              {ml.basket_rules?.skus_with_rules ?? "—"} anchor SKUs
            </div>
            <div className="kpi-sub">
              Mined from {ml.basket_rules?.total_orders_mined?.toLocaleString()} orders
            </div>
          </div>
          <div className="kpi-card">
            <div className="kpi-label">Push Frontend Transport</div>
            <div className="kpi-value" style={{ fontSize: "1.25rem", color: "#fbbf24" }}>
              <Server size={18} style={{ verticalAlign: "middle", marginRight: 6 }} />
              WS + SSE
            </div>
            <div className="kpi-sub">Push, not refresh (zero polling)</div>
          </div>
        </div>
      </div>
    </div>
  );
}
