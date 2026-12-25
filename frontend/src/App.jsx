import React, { useEffect, useState } from "react";
import {
  Activity,
  CloudRain,
  LayoutDashboard,
  Map,
  RotateCcw,
  ShoppingCart,
} from "lucide-react";
import CustomerApp from "./components/CustomerApp";
import StoreOpsDashboard from "./components/StoreOpsDashboard";
import NaviMumbaiMap from "./components/NaviMumbaiMap";
import PipelineMonitor from "./components/PipelineMonitor";

export default function App() {
  const [tab, setTab] = useState("ops");
  const [snapshot, setSnapshot] = useState(null);
  const [customerPulse, setCustomerPulse] = useState(null);
  const [pushStatus, setPushStatus] = useState("Connecting...");
  const [demoBusy, setDemoBusy] = useState(false);

  useEffect(() => {
    let wsOps = null;
    let sseOps = null;
    let closed = false;

    const handleOpsMsg = (msg) => {
      if (msg.type === "ops_snapshot") {
        setSnapshot(msg.data);
      } else if (msg.type === "alert") {
        setSnapshot((prev) =>
          prev ? { ...prev, alerts: [msg.data, ...(prev.alerts || [])].slice(0, 35) } : prev
        );
      }
    };

    const startSseFallback = () => {
      if (closed || sseOps) return;
      sseOps = new EventSource("/api/stream/ops");
      sseOps.onopen = () => setPushStatus("LIVE PUSH • SSE");
      sseOps.onmessage = (ev) => {
        try {
          handleOpsMsg(JSON.parse(ev.data));
        } catch {}
      };
      sseOps.onerror = () => setPushStatus("Reconnecting...");
    };

    try {
      const proto = window.location.protocol === "https:" ? "wss" : "ws";
      wsOps = new WebSocket(`${proto}://${window.location.host}/ws/ops`);
      const wsTimeout = setTimeout(() => {
        if (wsOps && wsOps.readyState !== WebSocket.OPEN) {
          wsOps.close();
          startSseFallback();
        }
      }, 2000);

      wsOps.onopen = () => {
        clearTimeout(wsTimeout);
        setPushStatus("LIVE PUSH • WS");
      };
      wsOps.onmessage = (ev) => {
        try {
          handleOpsMsg(JSON.parse(ev.data));
        } catch {}
      };
      wsOps.onerror = () => {
        clearTimeout(wsTimeout);
        startSseFallback();
      };
      wsOps.onclose = () => {
        if (!closed && !sseOps) startSseFallback();
      };
    } catch {
      startSseFallback();
    }

    const sseCust = new EventSource("/api/stream/customer");
    sseCust.onmessage = (ev) => {
      try {
        const msg = JSON.parse(ev.data);
        if (msg.type === "customer_pulse") setCustomerPulse(msg.data);
      } catch {}
    };

    return () => {
      closed = true;
      if (wsOps) wsOps.close();
      if (sseOps) sseOps.close();
      sseCust.close();
    };
  }, []);

  const triggerRainRush = async () => {
    setDemoBusy(true);
    try {
      await fetch("/api/demo/rain-rush", { method: "POST" });
    } finally {
      setDemoBusy(false);
    }
  };

  const resetDemo = async () => {
    setDemoBusy(true);
    try {
      await fetch("/api/demo/reset", { method: "POST" });
    } finally {
      setDemoBusy(false);
    }
  };

  const handleRestock = async (store_id, sku, qty) => {
    await fetch("/api/ops/restock", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ store_id, sku, qty }),
    });
  };

  const handleRunBatchEtl = async () => {
    await fetch("/api/ops/batch-etl", { method: "POST" });
  };

  const rainRushActive = snapshot?.scenario?.rain_rush_active || customerPulse?.rain_rush_active;
  const weather = snapshot?.scenario?.weather || customerPulse?.weather || "clear";

  return (
    <div className="app-shell">
      <header className="topbar">
        <div className="brand">
          <div className="brand-badge">QC</div>
          <div>
            <div className="brand-title">QuickCart</div>
            <div className="brand-sub">10-Minute Grocery Delivery • Navi Mumbai</div>
          </div>
        </div>

        <nav className="nav-tabs">
          <button className={`nav-tab ${tab === "ops" ? "active" : ""}`} onClick={() => setTab("ops")}>
            <LayoutDashboard size={15} /> Store-Ops
          </button>
          <button
            className={`nav-tab ${tab === "customer" ? "active" : ""}`}
            onClick={() => setTab("customer")}
          >
            <ShoppingCart size={15} /> Customer App
          </button>
          <button className={`nav-tab ${tab === "map" ? "active" : ""}`} onClick={() => setTab("map")}>
            <Map size={15} /> Navi Mumbai Map
          </button>
          <button
            className={`nav-tab ${tab === "pipeline" ? "active" : ""}`}
            onClick={() => setTab("pipeline")}
          >
            <Activity size={15} /> Big Data Pipeline
          </button>
        </nav>

        <div className="topbar-actions">
          <span className="pill live">
            <span className="dot-pulse" />
            {pushStatus}
          </span>
          <span className={`pill ${rainRushActive ? "rain" : ""}`}>
            {weather === "heavy_rain" ? "Heavy Rain (7 PM)" : `Weather: ${weather}`}
          </span>
          {!rainRushActive ? (
            <button className="btn btn-rain" disabled={demoBusy} onClick={triggerRainRush}>
              <CloudRain size={15} />
              Trigger 7 PM Rain Rush
            </button>
          ) : (
            <button className="btn btn-outline" disabled={demoBusy} onClick={resetDemo}>
              <RotateCcw size={15} />
              Reset Normal Ops
            </button>
          )}
        </div>
      </header>

      <main className="main-content">
        {rainRushActive && (
          <div className="rain-banner">
            <div>
              <strong>DEMO STORY ACTIVE: The 7 PM Rain Rush</strong>
              <div style={{ fontSize: "0.8rem", color: "#bae6fd", marginTop: 2 }}>
                1) Demand doubled for Tea, Snacks &amp; Bread • 2) Stock drained in Vashi (DS-01) &amp;
                Nerul (DS-02) • 3) Low-stock &amp; SLA alerts firing • 4) Orders auto-rerouting to
                nearby stores • 5) 4-hour batch forecast updated Restock List.
              </div>
            </div>
            <span className="badge badge-info">Real-Time Response</span>
          </div>
        )}

        {tab === "ops" && (
          <StoreOpsDashboard
            snapshot={snapshot}
            onRestock={handleRestock}
            onRunBatchEtl={handleRunBatchEtl}
          />
        )}
        {tab === "customer" && (
          <CustomerApp customerPulse={customerPulse} rainRushActive={rainRushActive} />
        )}
        {tab === "map" && <NaviMumbaiMap snapshot={snapshot} />}
        {tab === "pipeline" && (
          <PipelineMonitor snapshot={snapshot} onRunBatchEtl={handleRunBatchEtl} />
        )}
      </main>
    </div>
  );
}
