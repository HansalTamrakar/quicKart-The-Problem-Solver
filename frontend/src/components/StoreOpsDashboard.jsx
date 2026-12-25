import React from "react";
import {
  AlertTriangle,
  BarChart3,
  Clock,
  Flame,
  PackageCheck,
  RefreshCw,
  TrendingUp,
} from "lucide-react";

const HEAT_CATS = [
  "Tea & Coffee",
  "Snacks & Namkeen",
  "Bread & Bakery",
  "Dairy & Eggs",
  "Instant & Frozen",
];

function heatClass(val) {
  if (val <= 10) return "heat-cell heat-low";
  if (val <= 22) return "heat-cell heat-med";
  return "heat-cell heat-high";
}

export default function StoreOpsDashboard({ snapshot, onRestock, onRunBatchEtl }) {
  if (!snapshot) {
    return <div className="card">Connecting to QuickCart Live Stream...</div>;
  }

  const { kpis, store_heatmap, active_orders, alerts, funnel_5m, restock_list, gold } = snapshot;

  return (
    <div>
      <div className="grid-kpi">
        <div className="kpi-card">
          <div className="kpi-label">Active Live Orders</div>
          <div className="kpi-value">{kpis.active_orders_count}</div>
          <div className="kpi-sub">{kpis.rerouted_active} auto-rerouted</div>
        </div>
        <div className="kpi-card">
          <div className="kpi-label">Rider Fleet</div>
          <div className="kpi-value" style={{ color: "#34d399" }}>
            {kpis.free_riders}{" "}
            <span style={{ fontSize: "0.95rem", color: "#94a3b8" }}>
              / {kpis.free_riders + kpis.busy_riders} free
            </span>
          </div>
          <div className="kpi-sub">{kpis.busy_riders} currently delivering</div>
        </div>
        <div className="kpi-card">
          <div className="kpi-label">SLA Breaches (&gt;10m)</div>
          <div
            className="kpi-value"
            style={{ color: kpis.sla_breached_active > 0 ? "#f87171" : "#34d399" }}
          >
            {kpis.sla_breached_active}
          </div>
          <div className="kpi-sub">{kpis.sla_at_risk_active} orders at risk (&gt;8.2m)</div>
        </div>
        <div className="kpi-card">
          <div className="kpi-label">Gold 60d SLA Adherence</div>
          <div className="kpi-value" style={{ color: "#38bdf8" }}>
            {gold?.overall_sla_adherence_pct ?? 0}%
          </div>
          <div className="kpi-sub">Across 20 Navi Mumbai dark stores</div>
        </div>
        <div className="kpi-card">
          <div className="kpi-label">Active Alerts</div>
          <div className="kpi-value" style={{ color: "#fbbf24" }}>
            {kpis.alerts_count}
          </div>
          <div className="kpi-sub">Low-stock, SLA &amp; reroute stream</div>
        </div>
      </div>

      <div className="grid-2">
        <div className="card">
          <div className="card-header">
            <div className="card-title">
              <Flame size={17} color="#f59e0b" />
              Live Dark Store Stock Heatmap (20 Navi Mumbai Stores)
            </div>
            <span className="badge badge-info">Avg Units / SKU</span>
          </div>
          <div className="table-wrap">
            <table>
              <thead>
                <tr>
                  <th>Dark Store</th>
                  {HEAT_CATS.map((c) => (
                    <th key={c}>{c.split(" & ")[0]}</th>
                  ))}
                  <th>Low / Out</th>
                  <th>Riders</th>
                </tr>
              </thead>
              <tbody>
                {(store_heatmap || []).map((st) => (
                  <tr key={st.store_id}>
                    <td>
                      <div style={{ fontWeight: 700 }}>{st.store_id}</div>
                      <div style={{ fontSize: "0.7rem", color: "#94a3b8" }}>{st.zone}</div>
                    </td>
                    {HEAT_CATS.map((c) => {
                      const val = st.category_avg_stock?.[c] ?? 0;
                      return (
                        <td key={c}>
                          <div className={heatClass(val)}>{val}</div>
                        </td>
                      );
                    })}
                    <td>
                      <span className={st.out_of_stock_skus > 0 ? "badge badge-crit" : "badge badge-ok"}>
                        {st.low_stock_skus}L / {st.out_of_stock_skus}O
                      </span>
                    </td>
                    <td>
                      {st.free_riders}/{st.total_riders}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>

        <div className="card">
          <div className="card-header">
            <div className="card-title">
              <AlertTriangle size={17} color="#ef4444" />
              Real-Time Alert Stream (Push)
            </div>
            <span className="badge badge-crit">Live</span>
          </div>
          <div style={{ maxHeight: 350, overflowY: "auto" }}>
            {(alerts || []).length === 0 ? (
              <div style={{ color: "#94a3b8", fontSize: "0.82rem" }}>No alerts fired yet.</div>
            ) : (
              alerts.map((al) => (
                <div key={al.alert_id} className={`alert-item alert-${al.severity}`}>
                  <div>
                    <div style={{ display: "flex", alignItems: "center", gap: 6, marginBottom: 3 }}>
                      <span
                        className={`badge ${
                          al.severity === "CRITICAL"
                            ? "badge-crit"
                            : al.severity === "WARNING"
                            ? "badge-warn"
                            : "badge-info"
                        }`}
                      >
                        {al.alert_type}
                      </span>
                      <span style={{ fontWeight: 700, fontSize: "0.75rem" }}>{al.store_id}</span>
                    </div>
                    <div>{al.message}</div>
                  </div>
                  <span style={{ color: "#64748b", fontSize: "0.7rem", whiteSpace: "nowrap" }}>
                    {new Date(al.timestamp).toLocaleTimeString()}
                  </span>
                </div>
              ))
            )}
          </div>
        </div>
      </div>

      <div className="grid-2">
        <div className="card">
          <div className="card-header">
            <div className="card-title">
              <Clock size={17} color="#38bdf8" />
              Live Order SLA Timers (10-Min Promise)
            </div>
          </div>
          <div className="table-wrap">
            <table>
              <thead>
                <tr>
                  <th>Order</th>
                  <th>Store / Routing</th>
                  <th>Rider</th>
                  <th>Elapsed</th>
                  <th>ML ETA</th>
                  <th>SLA</th>
                </tr>
              </thead>
              <tbody>
                {(active_orders || []).map((o) => (
                  <tr key={o.order_id}>
                    <td>
                      <div style={{ fontWeight: 700 }}>{o.order_id}</div>
                      <div style={{ fontSize: "0.7rem", color: "#94a3b8" }}>₹{o.cart_value}</div>
                    </td>
                    <td>
                      <div>{o.store_name}</div>
                      {o.rerouted && (
                        <span className="badge badge-warn">
                          Rerouted from {o.preferred_store_id}
                        </span>
                      )}
                    </td>
                    <td>{o.rider_id}</td>
                    <td style={{ fontWeight: 700 }}>{o.elapsed_min?.toFixed(1)}m</td>
                    <td>{o.predicted_eta_min}m</td>
                    <td>
                      <span
                        className={`badge ${
                          o.sla_status === "BREACHED"
                            ? "badge-crit"
                            : o.sla_status === "AT_RISK"
                            ? "badge-warn"
                            : "badge-ok"
                        }`}
                      >
                        {o.sla_status}
                      </span>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>

        <div className="card">
          <div className="card-header">
            <div className="card-title">
              <BarChart3 size={17} color="#10b981" />
              5-Minute Tumbling Window Order Funnel
            </div>
          </div>
          <div className="table-wrap">
            <table>
              <thead>
                <tr>
                  <th>Win</th>
                  <th>Store</th>
                  <th>Placed</th>
                  <th>Rerouted</th>
                  <th>Delivered</th>
                  <th>Revenue</th>
                </tr>
              </thead>
              <tbody>
                {(funnel_5m || []).length === 0 ? (
                  <tr>
                    <td colSpan={6} style={{ color: "#94a3b8" }}>
                      Collecting 5-minute window events...
                    </td>
                  </tr>
                ) : (
                  funnel_5m.map((f) => (
                    <tr key={`${f.window}-${f.store_id}`}>
                      <td>{f.window}</td>
                      <td>
                        <strong>{f.store_id}</strong>{" "}
                        <span style={{ color: "#94a3b8", fontSize: "0.72rem" }}>{f.store_name}</span>
                      </td>
                      <td>{f.placed}</td>
                      <td>{f.rerouted}</td>
                      <td>{f.delivered}</td>
                      <td>₹{Math.round(f.revenue_inr)}</td>
                    </tr>
                  ))
                )}
              </tbody>
            </table>
          </div>
        </div>
      </div>

      <div className="grid-2">
        <div className="card">
          <div className="card-header">
            <div className="card-title">
              <PackageCheck size={17} color="#a78bfa" />
              AI 4-Hour Demand Forecast &amp; Restock List
            </div>
            <button className="btn btn-outline btn-sm" onClick={onRunBatchEtl}>
              <RefreshCw size={13} /> Refresh Forecast
            </button>
          </div>
          <div className="table-wrap">
            <table>
              <thead>
                <tr>
                  <th>Urgency</th>
                  <th>Store</th>
                  <th>SKU</th>
                  <th>Stock</th>
                  <th>4h Forecast</th>
                  <th>Action</th>
                </tr>
              </thead>
              <tbody>
                {(restock_list || []).map((r) => (
                  <tr key={`${r.store_id}-${r.sku}`}>
                    <td>
                      <span
                        className={`badge ${
                          r.urgency === "CRITICAL"
                            ? "badge-crit"
                            : r.urgency === "HIGH"
                            ? "badge-warn"
                            : "badge-info"
                        }`}
                      >
                        {r.urgency}
                      </span>
                    </td>
                    <td>
                      <strong>{r.store_id}</strong>
                      <div style={{ fontSize: "0.7rem", color: "#94a3b8" }}>{r.zone}</div>
                    </td>
                    <td>
                      <div style={{ fontWeight: 600 }}>{r.sku_name}</div>
                      <div style={{ fontSize: "0.7rem", color: "#94a3b8" }}>
                        {r.sku} • {r.category}
                      </div>
                    </td>
                    <td style={{ fontWeight: 700, color: r.current_stock <= 5 ? "#f87171" : "#f1f5f9" }}>
                      {r.current_stock}
                    </td>
                    <td style={{ fontWeight: 700 }}>{r.forecast_demand_4h}</td>
                    <td>
                      <button
                        className="btn btn-primary btn-sm"
                        onClick={() => onRestock(r.store_id, r.sku, r.suggested_restock_qty)}
                      >
                        +{r.suggested_restock_qty}
                      </button>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>

        <div className="card">
          <div className="card-header">
            <div className="card-title">
              <TrendingUp size={17} color="#38bdf8" />
              Gold Parquet Lakehouse — Top Store Revenue &amp; SLA
            </div>
          </div>
          <div className="table-wrap">
            <table>
              <thead>
                <tr>
                  <th>Store</th>
                  <th>Zone</th>
                  <th>Orders</th>
                  <th>Delivered</th>
                  <th>Rerouted</th>
                  <th>Revenue (INR)</th>
                </tr>
              </thead>
              <tbody>
                {(gold?.top_stores_revenue || []).map((g) => (
                  <tr key={g.store_id}>
                    <td>
                      <strong>{g.store_id}</strong>{" "}
                      <span style={{ color: "#94a3b8", fontSize: "0.72rem" }}>{g.store_name}</span>
                    </td>
                    <td>{g.zone}</td>
                    <td>{g.total_orders?.toLocaleString()}</td>
                    <td>{g.delivered_orders?.toLocaleString()}</td>
                    <td>{g.rerouted_orders}</td>
                    <td style={{ fontWeight: 700, color: "#34d399" }}>
                      ₹{Number(g.revenue_inr || 0).toLocaleString()}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      </div>
    </div>
  );
}
