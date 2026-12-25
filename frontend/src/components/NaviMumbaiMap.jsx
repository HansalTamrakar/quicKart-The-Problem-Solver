import React from "react";
import { MapPin, Navigation } from "lucide-react";

const LAT_MIN = 18.955;
const LAT_MAX = 19.175;
const LON_MIN = 72.985;
const LON_MAX = 73.145;

function project(lat, lon, w = 880, h = 520) {
  const x = ((lon - LON_MIN) / (LON_MAX - LON_MIN)) * (w - 80) + 40;
  const y = h - (((lat - LAT_MIN) / (LAT_MAX - LAT_MIN)) * (h - 70) + 35);
  return { x, y };
}

export default function NaviMumbaiMap({ snapshot }) {
  const stores = snapshot?.store_heatmap || [];
  const riders = snapshot?.riders || [];
  const activeOrders = snapshot?.active_orders || [];
  const rainRush = snapshot?.scenario?.rain_rush_active;

  return (
    <div className="card">
      <div className="card-header">
        <div className="card-title">
          <MapPin size={18} color="#38bdf8" />
          Navi Mumbai H3 Hex Mesh • 20 Dark Stores, Live Rider Fleet &amp; Reroute Arcs
        </div>
        <div style={{ display: "flex", gap: 10, fontSize: "0.75rem" }}>
          <span className="badge badge-ok">Healthy Store</span>
          <span className="badge badge-crit">Low/Drained Stock</span>
          <span className="badge badge-info">Free Rider</span>
          <span className="badge badge-warn">Rerouted Delivery</span>
        </div>
      </div>

      <div
        style={{
          background: "#050912",
          borderRadius: 10,
          border: "1px solid #1e293b",
          overflow: "hidden",
        }}
      >
        <svg viewBox="0 0 880 520" style={{ width: "100%", height: "auto", display: "block" }}>
          <defs>
            <pattern id="hexGrid" width="38" height="33" patternUnits="userSpaceOnUse">
              <path
                d="M19 0 L38 9.5 L38 23.5 L19 33 L0 23.5 L0 9.5 Z"
                fill="none"
                stroke={rainRush ? "rgba(56,189,248,0.12)" : "rgba(148,163,184,0.08)"}
                strokeWidth="1"
              />
            </pattern>
          </defs>
          <rect width="880" height="520" fill="url(#hexGrid)" />

          {activeOrders.map((o) => {
            const p1 = project(o.store_lat, o.store_lon);
            const p2 = project(o.lat, o.lon);
            return (
              <g key={o.order_id}>
                <line
                  x1={p1.x}
                  y1={p1.y}
                  x2={p2.x}
                  y2={p2.y}
                  stroke={o.rerouted ? "#f59e0b" : "#38bdf8"}
                  strokeWidth={o.rerouted ? 2.2 : 1.5}
                  strokeDasharray={o.rerouted ? "6 4" : "3 3"}
                  opacity="0.85"
                />
                <circle cx={p2.x} cy={p2.y} r="3.5" fill={o.rerouted ? "#fbbf24" : "#e2e8f0"} />
              </g>
            );
          })}

          {riders.map((r) => {
            const { x, y } = project(r.lat, r.lon);
            return (
              <circle
                key={r.rider_id}
                cx={x}
                cy={y}
                r={r.status === "busy" ? 4.2 : 2.8}
                fill={r.status === "busy" ? "#f43f5e" : "#38bdf8"}
                opacity={r.status === "busy" ? 0.95 : 0.65}
              >
                <title>
                  {r.rider_id} ({r.rider_name}) - {r.status}
                </title>
              </circle>
            );
          })}

          {stores.map((st) => {
            const { x, y } = project(st.lat, st.lon);
            const drained = st.out_of_stock_skus > 0 || st.low_stock_skus >= 5;
            return (
              <g key={st.store_id}>
                <circle
                  cx={x}
                  cy={y}
                  r={drained ? 11 : 8.5}
                  fill={drained ? "rgba(239,68,68,0.22)" : "rgba(16,185,129,0.2)"}
                  stroke={drained ? "#ef4444" : "#10b981"}
                  strokeWidth="2"
                />
                <circle cx={x} cy={y} r="3.5" fill={drained ? "#f87171" : "#34d399"} />
                <text x={x + 11} y={y + 4} fontSize="10" fontWeight="700" fill="#cbd5e1">
                  {st.store_id} ({st.zone})
                </text>
              </g>
            );
          })}
        </svg>
      </div>

      <div style={{ marginTop: 10, fontSize: "0.78rem", color: "#94a3b8", display: "flex", gap: 18 }}>
        <span>
          <Navigation size={13} style={{ verticalAlign: "middle", marginRight: 4 }} />
          H3 Resolution 8 Hex Cells mapped across Vashi, Nerul, Seawoods, Kharghar, Belapur, Airoli &amp; Panvel
        </span>
      </div>
    </div>
  );
}
