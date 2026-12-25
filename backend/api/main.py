"""FastAPI + WebSocket + SSE Backend for QuickCart 10-Minute Grocery Delivery."""
from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager
from typing import Any, Dict, List, Optional

from fastapi import FastAPI, HTTPException, Query, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from backend.config import ROOT_DIR
from backend.h3_utils import haversine_km
from backend.services.engine import QuickCartEngine
from backend.streaming.simulator import RAIN_RUSH_HERO_SKUS

engine = QuickCartEngine()


@asynccontextmanager
async def lifespan(app: FastAPI):
    engine.start(asyncio.get_running_loop())
    yield
    engine.stop()


app = FastAPI(
    title="QuickCart 10-Min Grocery Delivery API",
    version="1.0.0",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


class CartItemReq(BaseModel):
    sku: str
    qty: int = Field(ge=1, le=20, default=1)


class BasketRecReq(BaseModel):
    cart_skus: List[str] = Field(default_factory=list)
    limit: int = Field(default=5, ge=1, le=12)


class EstimateReq(BaseModel):
    lat: float = 19.0759
    lon: float = 72.9986
    items: List[CartItemReq]


class PlaceOrderReq(BaseModel):
    customer_id: str = "CUST-LIVE-001"
    customer_name: str = "Aarav Sharma"
    lat: float = 19.0759
    lon: float = 72.9986
    items: List[CartItemReq]


class RestockReq(BaseModel):
    store_id: str
    sku: str
    qty: int = Field(default=35, ge=1, le=200)


@app.get("/api/health")
def health() -> Dict[str, Any]:
    return {
        "status": "ok",
        "broker": engine.broker.backend_type,
        "state_store": engine.state.backend_type,
        "rain_rush_active": engine.simulator.rain_rush_active,
        "weather": engine.simulator.weather,
    }


@app.get("/api/stores")
def get_stores() -> List[Dict[str, Any]]:
    return engine.get_store_heatmap()


@app.get("/api/catalogue")
def get_catalogue(
    lat: float = Query(19.0759),
    lon: float = Query(72.9986),
    category: Optional[str] = Query(None),
    search: Optional[str] = Query(None),
    in_stock_only: bool = Query(True),
    limit: int = Query(60, ge=1, le=250),
) -> Dict[str, Any]:
    stores_sorted = sorted(
        engine.stores_df.to_dict("records"),
        key=lambda s: haversine_km(lat, lon, s["lat"], s["lon"]),
    )
    nearest_store = stores_sorted[0]
    nearest_inv = engine.state.hgetall_int(f"inv:{nearest_store['store_id']}")
    backup_invs = [engine.state.hgetall_int(f"inv:{s['store_id']}") for s in stores_sorted[1:4]]

    df = engine.catalogue_df
    if category and category != "All":
        df = df[df["category"] == category]
    if search:
        q = search.strip().lower()
        df = df[
            df["name"].str.lower().str.contains(q, regex=False)
            | df["category"].str.lower().str.contains(q, regex=False)
            | df["sku"].str.lower().str.contains(q, regex=False)
        ]
    else:
        hero_set = set(RAIN_RUSH_HERO_SKUS)
        df = df.assign(_hero=df["sku"].isin(hero_set)).sort_values(
            ["_hero", "popularity_weight"], ascending=[False, False]
        )

    items_out: List[Dict[str, Any]] = []
    for rec in df.head(limit * 2).to_dict("records"):
        sku = rec["sku"]
        local_stock = nearest_inv.get(sku, 0)
        nearby_stock = max([local_stock] + [b.get(sku, 0) for b in backup_invs])
        if in_stock_only and nearby_stock <= 0:
            continue
        items_out.append(
            {
                "sku": sku,
                "name": rec["name"],
                "category": rec["category"],
                "brand": rec["brand"],
                "pack_size": rec["pack_size"],
                "unit_price_inr": rec["unit_price_inr"],
                "is_rain_rush_item": bool(rec["is_rain_rush_item"]),
                "local_store_stock": local_stock,
                "nearby_max_stock": nearby_stock,
                "reroute_needed_if_ordered": local_stock <= 0 and nearby_stock > 0,
            }
        )
        if len(items_out) >= limit:
            break

    categories = ["All"] + sorted(engine.catalogue_df["category"].unique().tolist())
    return {
        "nearest_store": nearest_store,
        "categories": categories,
        "total_catalogue_skus": len(engine.catalogue_df),
        "items": items_out,
    }


@app.post("/api/recommendations/basket")
def recommend_basket(req: BasketRecReq) -> Dict[str, Any]:
    recs = engine.ai.recommend_basket(req.cart_skus, limit=req.limit)
    return {"recommendations": recs}


@app.post("/api/orders/estimate")
def estimate_order(req: EstimateReq) -> Dict[str, Any]:
    if not req.items:
        raise HTTPException(status_code=400, detail="Cart is empty")
    res = engine.order_service.find_eligible_store_and_eta(
        lat=req.lat,
        lon=req.lon,
        items=[it.model_dump() for it in req.items],
        weather=engine.simulator.weather,
        sim_hour=engine.simulator.sim_hour,
    )
    if not res["eligible"]:
        raise HTTPException(status_code=409, detail=res["error"])
    return res


@app.post("/api/orders")
def place_order(req: PlaceOrderReq) -> Dict[str, Any]:
    if not req.items:
        raise HTTPException(status_code=400, detail="Cart is empty")
    res = engine.order_service.place_order(
        customer_id=req.customer_id,
        customer_name=req.customer_name,
        lat=req.lat,
        lon=req.lon,
        items=[it.model_dump() for it in req.items],
        weather=engine.simulator.weather,
        sim_hour=engine.simulator.sim_hour,
        source="customer_app",
    )
    if not res["accepted"]:
        raise HTTPException(status_code=409, detail=res["reason"])
    return res


@app.get("/api/orders/{order_id}")
def get_order(order_id: str) -> Dict[str, Any]:
    order = engine.order_service.get_order(order_id)
    if not order:
        raise HTTPException(status_code=404, detail="Order not found")
    return order


@app.get("/api/ops/snapshot")
def get_ops_snapshot() -> Dict[str, Any]:
    return engine.get_ops_snapshot()


@app.post("/api/ops/restock")
def dispatch_restock(req: RestockReq) -> Dict[str, Any]:
    res = engine.order_service.restock_sku(req.store_id, req.sku, req.qty)
    engine.refresh_batch_etl()
    return {"status": "restocked", **res}


@app.post("/api/ops/batch-etl")
def trigger_batch_etl() -> Dict[str, Any]:
    summary = engine.refresh_batch_etl()
    return {"status": "completed", "summary": summary, "restock_list": engine.restock_list[:30]}


@app.post("/api/demo/rain-rush")
def trigger_rain_rush() -> Dict[str, Any]:
    res = engine.simulator.trigger_rain_rush()
    engine.refresh_batch_etl()
    snapshot = engine.get_ops_snapshot()
    engine._broadcast("ops", {"type": "ops_snapshot", "data": snapshot})
    engine._broadcast(
        "customer",
        {
            "type": "customer_pulse",
            "data": {
                "weather": engine.simulator.weather,
                "rain_rush_active": True,
                "sim_hour": engine.simulator.sim_hour,
                "active_orders": engine.order_service.get_active_orders()[:15],
            },
        },
    )
    return {"status": "activated", **res}


@app.post("/api/demo/reset")
def reset_demo() -> Dict[str, Any]:
    res = engine.simulator.reset_normal()
    engine.refresh_batch_etl()
    engine._broadcast("ops", {"type": "ops_snapshot", "data": engine.get_ops_snapshot()})
    return {"status": "reset", **res}


@app.websocket("/ws/ops")
async def ws_ops(websocket: WebSocket) -> None:
    await websocket.accept()
    q = engine.register_queue("ops")
    try:
        await websocket.send_json({"type": "ops_snapshot", "data": engine.get_ops_snapshot()})
        while True:
            msg = await q.get()
            await websocket.send_json(msg)
    except WebSocketDisconnect:
        pass
    finally:
        engine.unregister_queue("ops", q)


@app.websocket("/ws/customer")
async def ws_customer(websocket: WebSocket) -> None:
    await websocket.accept()
    q = engine.register_queue("customer")
    try:
        await websocket.send_json(
            {
                "type": "customer_pulse",
                "data": {
                    "weather": engine.simulator.weather,
                    "rain_rush_active": engine.simulator.rain_rush_active,
                    "sim_hour": engine.simulator.sim_hour,
                    "active_orders": engine.order_service.get_active_orders()[:15],
                },
            }
        )
        while True:
            msg = await q.get()
            await websocket.send_json(msg)
    except WebSocketDisconnect:
        pass
    finally:
        engine.unregister_queue("customer", q)


@app.get("/api/stream/ops")
async def sse_ops():
    q = engine.register_queue("ops")

    async def event_gen():
        try:
            init_payload = json.dumps({"type": "ops_snapshot", "data": engine.get_ops_snapshot()})
            yield f"data: {init_payload}\n\n"
            while True:
                try:
                    msg = await asyncio.wait_for(q.get(), timeout=5.0)
                    yield f"data: {json.dumps(msg)}\n\n"
                except asyncio.TimeoutError:
                    yield ": keepalive\n\n"
        finally:
            engine.unregister_queue("ops", q)

    return StreamingResponse(event_gen(), media_type="text/event-stream")


@app.get("/api/stream/customer")
async def sse_customer():
    q = engine.register_queue("customer")

    async def event_gen():
        try:
            init_payload = json.dumps(
                {
                    "type": "customer_pulse",
                    "data": {
                        "weather": engine.simulator.weather,
                        "rain_rush_active": engine.simulator.rain_rush_active,
                        "sim_hour": engine.simulator.sim_hour,
                        "active_orders": engine.order_service.get_active_orders()[:15],
                    },
                }
            )
            yield f"data: {init_payload}\n\n"
            while True:
                try:
                    msg = await asyncio.wait_for(q.get(), timeout=5.0)
                    yield f"data: {json.dumps(msg)}\n\n"
                except asyncio.TimeoutError:
                    yield ": keepalive\n\n"
        finally:
            engine.unregister_queue("customer", q)

    return StreamingResponse(event_gen(), media_type="text/event-stream")


_dist_dir = ROOT_DIR / "frontend" / "dist"
if _dist_dir.exists():
    app.mount("/", StaticFiles(directory=str(_dist_dir), html=True), name="frontend")
