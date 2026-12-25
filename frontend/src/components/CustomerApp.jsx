import React, { useEffect, useState } from "react";
import {
  CheckCircle2,
  Clock,
  MapPin,
  Navigation,
  Plus,
  Search,
  ShoppingBag,
  Sparkles,
  Store,
  Truck,
  Zap,
} from "lucide-react";

const CUSTOMER_ZONES = [
  { label: "Vashi Sector 17 (Near DS-01)", lat: 19.0759, lon: 72.9986 },
  { label: "Nerul West (Near DS-02)", lat: 19.0338, lon: 73.0196 },
  { label: "Seawoods Grand (Near DS-03)", lat: 19.0218, lon: 73.0185 },
  { label: "Kharghar Sec 12 (Near DS-04)", lat: 19.0473, lon: 73.0699 },
  { label: "Belapur CBD (Near DS-05)", lat: 19.0188, lon: 73.0394 },
  { label: "Airoli Sector 5 (Near DS-10)", lat: 19.1579, lon: 72.9990 },
  { label: "New Panvel (Near DS-16)", lat: 18.9936, lon: 73.1175 },
  { label: "Ulwe Sector 19 (Near DS-17)", lat: 18.9698, lon: 73.0265 },
];

export default function CustomerApp({ customerPulse, rainRushActive }) {
  const [zoneIdx, setZoneIdx] = useState(0);
  const [search, setSearch] = useState("");
  const [category, setCategory] = useState("All");
  const [categories, setCategories] = useState(["All"]);
  const [catalogue, setCatalogue] = useState([]);
  const [nearestStore, setNearestStore] = useState(null);
  const [totalSkus, setTotalSkus] = useState(2000);
  const [cart, setCart] = useState([]);
  const [recommendations, setRecommendations] = useState([]);
  const [estimate, setEstimate] = useState(null);
  const [estimateErr, setEstimateErr] = useState("");
  const [trackedOrder, setTrackedOrder] = useState(null);
  const [placing, setPlacing] = useState(false);

  const zone = CUSTOMER_ZONES[zoneIdx];

  const fetchCatalogue = async () => {
    const params = new URLSearchParams({
      lat: String(zone.lat),
      lon: String(zone.lon),
      in_stock_only: "true",
      limit: "48",
    });
    if (category !== "All") params.set("category", category);
    if (search.trim()) params.set("search", search.trim());
    const res = await fetch(`/api/catalogue?${params.toString()}`);
    if (res.ok) {
      const data = await res.json();
      setCatalogue(data.items || []);
      setCategories(data.categories || ["All"]);
      setNearestStore(data.nearest_store || null);
      setTotalSkus(data.total_catalogue_skus || 2000);
    }
  };

  useEffect(() => {
    fetchCatalogue();
  }, [zoneIdx, category, search, rainRushActive]);

  useEffect(() => {
    if (cart.length === 0) {
      setEstimate(null);
      setEstimateErr("");
      setRecommendations([]);
      return;
    }

    const fetchRecs = async () => {
      const res = await fetch("/api/recommendations/basket", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ cart_skus: cart.map((c) => c.sku), limit: 4 }),
      });
      if (res.ok) {
        const d = await res.json();
        setRecommendations(d.recommendations || []);
      }
    };

    const fetchEstimate = async () => {
      const res = await fetch("/api/orders/estimate", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          lat: zone.lat,
          lon: zone.lon,
          items: cart.map((c) => ({ sku: c.sku, qty: c.qty })),
        }),
      });
      if (res.ok) {
        setEstimate(await res.json());
        setEstimateErr("");
      } else {
        const err = await res.json().catch(() => ({}));
        setEstimate(null);
        setEstimateErr(err.detail || "Unable to route basket");
      }
    };

    fetchRecs();
    fetchEstimate();
  }, [cart, zoneIdx, rainRushActive]);

  useEffect(() => {
    if (!trackedOrder || trackedOrder.status === "delivered") return;
    const match = (customerPulse?.active_orders || []).find(
      (o) => o.order_id === trackedOrder.order_id
    );
    if (match) {
      setTrackedOrder(match);
    } else {
      fetch(`/api/orders/${trackedOrder.order_id}`)
        .then((r) => (r.ok ? r.json() : null))
        .then((o) => o && setTrackedOrder(o))
        .catch(() => {});
    }
  }, [customerPulse]);

  const addToCart = (item) => {
    setCart((prev) => {
      const existing = prev.find((c) => c.sku === item.sku);
      if (existing) {
        return prev.map((c) => (c.sku === item.sku ? { ...c, qty: c.qty + 1 } : c));
      }
      return [...prev, { ...item, qty: 1 }];
    });
  };

  const updateQty = (sku, delta) => {
    setCart((prev) =>
      prev
        .map((c) => (c.sku === sku ? { ...c, qty: c.qty + delta } : c))
        .filter((c) => c.qty > 0)
    );
  };

  const placeOrder = async () => {
    if (cart.length === 0) return;
    setPlacing(true);
    try {
      const res = await fetch("/api/orders", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          customer_id: "CUST-DEMO-01",
          customer_name: "Priya Kulkarni",
          lat: zone.lat,
          lon: zone.lon,
          items: cart.map((c) => ({ sku: c.sku, qty: c.qty })),
        }),
      });
      if (res.ok) {
        const d = await res.json();
        setTrackedOrder(d.order);
        setCart([]);
        fetchCatalogue();
      } else {
        const err = await res.json().catch(() => ({}));
        setEstimateErr(err.detail || "Order failed");
      }
    } finally {
      setPlacing(false);
    }
  };

  const cartTotal = cart.reduce((acc, c) => acc + c.unit_price_inr * c.qty, 0);

  return (
    <div className="grid-2">
      <div>
        <div className="card">
          <div className="card-header" style={{ flexWrap: "wrap" }}>
            <div className="card-title">
              <ShoppingBag size={18} color="#10b981" />
              Customer Storefront ({totalSkus.toLocaleString()} SKUs • In-Stock Live)
            </div>
            <div style={{ display: "flex", alignItems: "center", gap: 8 }}>
              <MapPin size={15} color="#38bdf8" />
              <select
                className="select"
                value={zoneIdx}
                onChange={(e) => setZoneIdx(Number(e.target.value))}
              >
                {CUSTOMER_ZONES.map((z, idx) => (
                  <option key={z.label} value={idx}>
                    {z.label}
                  </option>
                ))}
              </select>
            </div>
          </div>

          {nearestStore && (
            <div
              style={{
                display: "flex",
                justifyContent: "space-between",
                alignItems: "center",
                padding: "8px 12px",
                marginBottom: 12,
                borderRadius: 8,
                background: "rgba(16, 185, 129, 0.08)",
                border: "1px solid rgba(16, 185, 129, 0.25)",
                fontSize: "0.8rem",
              }}
            >
              <span>
                Nearest Dark Store: <strong>{nearestStore.store_name}</strong> ({nearestStore.store_id})
              </span>
              <span className="badge badge-ok">10-Min Promise Active</span>
            </div>
          )}

          <div style={{ display: "flex", gap: 10, marginBottom: 14, flexWrap: "wrap" }}>
            <div style={{ position: "relative", flex: 1, minWidth: 200 }}>
              <Search
                size={15}
                style={{ position: "absolute", left: 10, top: 10, color: "#94a3b8" }}
              />
              <input
                className="input"
                style={{ width: "100%", paddingLeft: 32 }}
                placeholder="Search Tea, Chips, Bread, Milk, SKU..."
                value={search}
                onChange={(e) => setSearch(e.target.value)}
              />
            </div>
            <select
              className="select"
              value={category}
              onChange={(e) => setCategory(e.target.value)}
            >
              {categories.map((c) => (
                <option key={c} value={c}>
                  {c}
                </option>
              ))}
            </select>
          </div>

          <div className="sku-grid">
            {catalogue.map((item) => (
              <div key={item.sku} className="sku-card">
                <div>
                  <div style={{ display: "flex", justifyContent: "space-between", gap: 6 }}>
                    <span className="badge badge-info">{item.category}</span>
                    {item.reroute_needed_if_ordered ? (
                      <span className="badge badge-warn">Nearby Store Stock</span>
                    ) : (
                      <span className="badge badge-ok">{item.local_store_stock} in stock</span>
                    )}
                  </div>
                  <div style={{ fontWeight: 700, fontSize: "0.88rem", marginTop: 8 }}>
                    {item.name}
                  </div>
                  <div style={{ fontSize: "0.73rem", color: "#94a3b8", marginTop: 2 }}>
                    {item.sku} • {item.pack_size}
                  </div>
                </div>
                <div
                  style={{
                    display: "flex",
                    alignItems: "center",
                    justifyContent: "space-between",
                    marginTop: 6,
                  }}
                >
                  <span style={{ fontWeight: 800, fontSize: "0.95rem" }}>
                    ₹{item.unit_price_inr}
                  </span>
                  <button className="btn btn-primary btn-sm" onClick={() => addToCart(item)}>
                    <Plus size={14} /> Add
                  </button>
                </div>
              </div>
            ))}
          </div>
        </div>
      </div>

      <div>
        {trackedOrder && (
          <div
            className="card"
            style={{
              borderColor:
                trackedOrder.status === "delivered"
                  ? "rgba(16,185,129,0.5)"
                  : "rgba(56,189,248,0.5)",
              background: "linear-gradient(180deg, rgba(15,23,42,0.95), rgba(19,29,51,0.95))",
            }}
          >
            <div className="card-header">
              <div className="card-title">
                <Truck size={18} color="#38bdf8" />
                Live Order Tracking • {trackedOrder.order_id}
              </div>
              <span
                className={`badge ${
                  trackedOrder.status === "delivered" ? "badge-ok" : "badge-info"
                }`}
              >
                {trackedOrder.status.toUpperCase().replace(/_/g, " ")}
              </span>
            </div>

            {trackedOrder.rerouted && (
              <div
                style={{
                  padding: "8px 10px",
                  borderRadius: 8,
                  background: "rgba(245, 158, 11, 0.14)",
                  border: "1px solid rgba(245, 158, 11, 0.4)",
                  fontSize: "0.78rem",
                  marginBottom: 10,
                }}
              >
                <strong>Smart Auto-Reroute:</strong> Nearest store{" "}
                <em>{trackedOrder.preferred_store_name}</em> was out of stock. Routed cleanly to{" "}
                <strong>{trackedOrder.store_name}</strong> with all items available!
              </div>
            )}

            <div style={{ display: "grid", gridTemplateColumns: "1fr 1fr", gap: 10, fontSize: "0.8rem" }}>
              <div>
                <div style={{ color: "#94a3b8", fontSize: "0.72rem" }}>Fulfilling Dark Store</div>
                <div style={{ fontWeight: 700 }}>{trackedOrder.store_name}</div>
              </div>
              <div>
                <div style={{ color: "#94a3b8", fontSize: "0.72rem" }}>Assigned Rider</div>
                <div style={{ fontWeight: 700 }}>
                  {trackedOrder.rider_name} ({trackedOrder.rider_id})
                </div>
              </div>
              <div>
                <div style={{ color: "#94a3b8", fontSize: "0.72rem" }}>ML Checkout ETA</div>
                <div style={{ fontWeight: 700, color: "#34d399" }}>
                  {trackedOrder.predicted_eta_min} min (Distance {trackedOrder.distance_km} km)
                </div>
              </div>
              <div>
                <div style={{ color: "#94a3b8", fontSize: "0.72rem" }}>Rider GPS Ping</div>
                <div style={{ fontWeight: 700 }}>
                  {trackedOrder.rider_lat?.toFixed(4)}, {trackedOrder.rider_lon?.toFixed(4)}
                </div>
              </div>
            </div>

            <div style={{ marginTop: 12 }}>
              <div style={{ height: 8, borderRadius: 99, background: "#1e293b", overflow: "hidden" }}>
                <div
                  style={{
                    height: "100%",
                    width:
                      trackedOrder.status === "delivered"
                        ? "100%"
                        : trackedOrder.status === "out_for_delivery"
                        ? "65%"
                        : "25%",
                    background: "linear-gradient(90deg, #10b981, #38bdf8)",
                    transition: "width 0.5s ease",
                  }}
                />
              </div>
            </div>
          </div>
        )}

        <div className="card">
          <div className="card-header">
            <div className="card-title">
              <Zap size={18} color="#f59e0b" />
              Your Basket ({cart.reduce((a, b) => a + b.qty, 0)} items)
            </div>
            {cart.length > 0 && (
              <button className="btn btn-outline btn-sm" onClick={() => setCart([])}>
                Clear
              </button>
            )}
          </div>

          {cart.length === 0 ? (
            <div style={{ color: "#94a3b8", fontSize: "0.84rem", padding: "14px 0" }}>
              Add items from the catalogue (try Tea, Chips, or Bread!) to see real-time ML ETA
              prediction, smart store routing, and Frequently Bought Together recommendations.
            </div>
          ) : (
            <>
              {cart.map((c) => (
                <div
                  key={c.sku}
                  style={{
                    display: "flex",
                    justifyContent: "space-between",
                    alignItems: "center",
                    padding: "8px 0",
                    borderBottom: "1px solid #1e293b",
                    fontSize: "0.84rem",
                  }}
                >
                  <div>
                    <div style={{ fontWeight: 600 }}>{c.name}</div>
                    <div style={{ fontSize: "0.73rem", color: "#94a3b8" }}>
                      ₹{c.unit_price_inr} each
                    </div>
                  </div>
                  <div style={{ display: "flex", alignItems: "center", gap: 8 }}>
                    <button className="btn btn-outline btn-sm" onClick={() => updateQty(c.sku, -1)}>
                      -
                    </button>
                    <span style={{ fontWeight: 700, minWidth: 16, textAlign: "center" }}>{c.qty}</span>
                    <button className="btn btn-outline btn-sm" onClick={() => updateQty(c.sku, 1)}>
                      +
                    </button>
                  </div>
                </div>
              ))}

              {recommendations.length > 0 && (
                <div
                  style={{
                    marginTop: 14,
                    padding: 12,
                    borderRadius: 10,
                    background: "rgba(167, 139, 250, 0.08)",
                    border: "1px solid rgba(167, 139, 250, 0.3)",
                  }}
                >
                  <div
                    style={{
                      display: "flex",
                      alignItems: "center",
                      gap: 6,
                      fontSize: "0.8rem",
                      fontWeight: 700,
                      color: "#c4b5fd",
                      marginBottom: 8,
                    }}
                  >
                    <Sparkles size={15} />
                    Frequently Bought Together (Basket AI • +5 Bonus)
                  </div>
                  <div style={{ display: "flex", flexDirection: "column", gap: 7 }}>
                    {recommendations.map((rec) => (
                      <div
                        key={rec.sku}
                        style={{
                          display: "flex",
                          justifyContent: "space-between",
                          alignItems: "center",
                          fontSize: "0.78rem",
                        }}
                      >
                        <div>
                          <div style={{ fontWeight: 600 }}>{rec.name}</div>
                          <div style={{ color: "#94a3b8", fontSize: "0.7rem" }}>
                            Pairs with {rec.triggered_by_name} • Lift {rec.lift}x (
                            {Math.round(rec.confidence * 100)}% conf)
                          </div>
                        </div>
                        <button
                          className="btn btn-outline btn-sm"
                          onClick={() =>
                            addToCart({
                              sku: rec.sku,
                              name: rec.name,
                              category: rec.category,
                              unit_price_inr: rec.unit_price_inr,
                            })
                          }
                        >
                          + ₹{rec.unit_price_inr}
                        </button>
                      </div>
                    ))}
                  </div>
                </div>
              )}

              {estimate && (
                <div
                  style={{
                    marginTop: 14,
                    padding: 12,
                    borderRadius: 10,
                    background: estimate.rerouted
                      ? "rgba(245, 158, 11, 0.12)"
                      : "rgba(16, 185, 129, 0.1)",
                    border: `1px solid ${
                      estimate.rerouted ? "rgba(245, 158, 11, 0.4)" : "rgba(16, 185, 129, 0.35)"
                    }`,
                  }}
                >
                  <div style={{ display: "flex", justifyContent: "space-between", alignItems: "center" }}>
                    <span style={{ display: "flex", alignItems: "center", gap: 6, fontWeight: 700 }}>
                      <Clock size={16} color="#34d399" />
                      AI Delivery Estimate: {estimate.predicted_eta_min} mins
                    </span>
                    <span className="badge badge-ok">SLA ≤ 10m</span>
                  </div>
                  <div style={{ fontSize: "0.76rem", color: "#cbd5e1", marginTop: 6 }}>
                    <Store size={13} style={{ verticalAlign: "middle", marginRight: 4 }} />
                    Fulfilling from <strong>{estimate.store.store_name}</strong> ({estimate.distance_km} km,{" "}
                    {estimate.free_riders_nearby} free riders nearby)
                  </div>
                  {estimate.rerouted && (
                    <div style={{ fontSize: "0.75rem", color: "#fcd34d", marginTop: 5 }}>
                      <Navigation size={13} style={{ verticalAlign: "middle", marginRight: 4 }} />
                      Auto-rerouted from <strong>{estimate.preferred_store.store_name}</strong> (missing{" "}
                      {estimate.missing_in_preferred.join(", ")})
                    </div>
                  )}
                </div>
              )}

              {estimateErr && (
                <div style={{ marginTop: 10, color: "#f87171", fontSize: "0.8rem" }}>{estimateErr}</div>
              )}

              <div
                style={{
                  display: "flex",
                  justifyContent: "space-between",
                  alignItems: "center",
                  marginTop: 16,
                }}
              >
                <div>
                  <div style={{ fontSize: "0.74rem", color: "#94a3b8" }}>Total Payable</div>
                  <div style={{ fontSize: "1.25rem", fontWeight: 800 }}>₹{cartTotal}</div>
                </div>
                <button className="btn btn-primary" disabled={placing || !estimate} onClick={placeOrder}>
                  <CheckCircle2 size={16} />
                  {placing ? "Dispatching Rider..." : "Place 10-Min Order"}
                </button>
              </div>
            </>
          )}
        </div>
      </div>
    </div>
  );
}
