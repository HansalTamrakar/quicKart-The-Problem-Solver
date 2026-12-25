"""Generate QuickCart reference datasets for Navi Mumbai quick-commerce.

Creates:
1. 20 Dark Stores across Navi Mumbai with OSM-based lat/lon, H3 hex index, and capacity.
2. 2,000 SKUs Product Catalogue across 10 grocery categories.
3. 60 days of realistic Order History with weather, festival flags, and basket co-occurrence patterns.
"""
from __future__ import annotations

import json
import random
from datetime import datetime, timedelta
from typing import Any, Dict, List

import numpy as np
import pandas as pd
from faker import Faker

from backend.config import H3_RESOLUTION, REFERENCE_DIR
from backend.h3_utils import estimate_travel_minutes, haversine_km, latlng_to_h3

fake = Faker("en_IN")
Faker.seed(42)

NAVI_MUMBAI_STORES = [
    ("DS-01", "Vashi Sector 17 Hub", "Vashi", 19.0759, 72.9986, 18000),
    ("DS-02", "Nerul West Dark Store", "Nerul", 19.0338, 73.0196, 17500),
    ("DS-03", "Seawoods Grand Hub", "Seawoods", 19.0218, 73.0185, 19000),
    ("DS-04", "Kharghar Sector 12", "Kharghar", 19.0473, 73.0699, 18500),
    ("DS-05", "Belapur CBD Express", "Belapur", 19.0188, 73.0394, 16500),
    ("DS-06", "Sanpada Sector 4", "Sanpada", 19.0637, 73.0112, 15000),
    ("DS-07", "Juinagar Station Hub", "Juinagar", 19.0543, 73.0194, 14500),
    ("DS-08", "Kopar Khairane Sec 11", "Kopar Khairane", 19.1032, 73.0056, 16000),
    ("DS-09", "Ghansoli Central", "Ghansoli", 19.1243, 73.0014, 15500),
    ("DS-10", "Airoli Sector 5", "Airoli", 19.1579, 72.9990, 17000),
    ("DS-11", "Turbhe MIDC Depot", "Turbhe", 19.0772, 73.0189, 20000),
    ("DS-12", "Rabale Tech Park", "Rabale", 19.1388, 73.0110, 14000),
    ("DS-13", "Mahape IT Hub", "Mahape", 19.1105, 73.0258, 15000),
    ("DS-14", "Kamothe Sector 21", "Kamothe", 19.0176, 73.0956, 16000),
    ("DS-15", "Kalamboli Circle", "Kalamboli", 19.0334, 73.1066, 16500),
    ("DS-16", "New Panvel East", "Panvel", 18.9936, 73.1175, 17500),
    ("DS-17", "Ulwe Sector 19", "Ulwe", 18.9698, 73.0265, 15000),
    ("DS-18", "Palm Beach Moraj", "Palm Beach", 19.0472, 73.0018, 16000),
    ("DS-19", "Taloja Phase 1", "Taloja", 19.0668, 73.1319, 14500),
    ("DS-20", "Kharghar Central Park", "Kharghar", 19.0645, 73.0650, 17000),
]

CATEGORY_SPECS: List[Dict[str, Any]] = [
    {
        "category": "Tea & Coffee",
        "count": 160,
        "brands": ["Tata Tea", "Brooke Bond", "Wagh Bakri", "Society", "Nescafe", "Bru", "Girnar", "Twinings"],
        "items": [
            "Assam Gold Tea", "Masala Chai Blend", "Ginger Elaichi Chai", "Darjeeling Leaf Tea",
            "Green Tea Tulsi", "Filter Coffee Roast", "Instant Espresso", "Cardamom Chai Premix",
            "Kashmiri Kahwa", "Lemon Iced Tea Mix",
        ],
        "packs": ["100g", "250g", "500g", "25 bags"],
        "price_range": (65, 390),
        "rain_rush": True,
        "perishable": False,
    },
    {
        "category": "Snacks & Namkeen",
        "count": 240,
        "brands": ["Haldiram", "Balaji", "Lay's", "Kurkure", "Bikaji", "Chitale", "Too Yumm", "Britannia"],
        "items": [
            "Classic Salted Chips", "Aloo Bhujia", "Masala Peanuts", "Roasted Makhana",
            "Khatta Meetha Mix", "Peri Peri Nachos", "Cheese Popcorn", "Punjabi Samosa Pack",
            "Kanda Bhajiya Mix", "Marie Gold Biscuits", "Butter Jeera Biscuits", "Choco Chip Cookies",
        ],
        "packs": ["75g", "150g", "200g", "400g"],
        "price_range": (20, 185),
        "rain_rush": True,
        "perishable": False,
    },
    {
        "category": "Bread & Bakery",
        "count": 160,
        "brands": ["Modern", "Britannia", "Harvest Gold", "Wibs", "Theobroma", "Monginis", "English Oven"],
        "items": [
            "Whole Wheat Bread", "White Sandwich Loaf", "Multigrain Bread", "Mumbai Ladi Pav",
            "Burger Buns", "Garlic Herb Bread", "Butter Croissant", "Milk Toast Rusk",
            "Brownie Slice", "Masala Kulcha",
        ],
        "packs": ["200g", "400g", "6 pcs", "4 pcs"],
        "price_range": (35, 195),
        "rain_rush": True,
        "perishable": True,
    },
    {
        "category": "Dairy & Eggs",
        "count": 200,
        "brands": ["Amul", "Mother Dairy", "Gowardhan", "Epigamia", "Provilac", "Keventers", "FarmFresh"],
        "items": [
            "Taaza Toned Milk", "Full Cream Milk", "Malai Paneer", "Fresh Dahi Curd",
            "Salted Butter", "Cheese Slices", "Farm Fresh Eggs", "Greek Yogurt",
            "Cow Ghee", "Buttermilk Chaas",
        ],
        "packs": ["200g", "500ml", "1L", "6 pcs", "12 pcs"],
        "price_range": (28, 560),
        "rain_rush": False,
        "perishable": True,
    },
    {
        "category": "Fruits & Vegetables",
        "count": 240,
        "brands": ["QuickFarm", "Sahyadri", "FreshPick", "KisanConnect"],
        "items": [
            "Desi Tomatoes", "Nashik Red Onions", "Agra Potatoes", "Fresh Ginger",
            "Green Chillies", "Fresh Coriander", "Robusta Bananas", "Alphonso Mangoes",
            "Baby Spinach", "Shimla Apples", "Pomegranate", "Sweet Corn",
        ],
        "packs": ["250g", "500g", "1kg", "1 bunch"],
        "price_range": (25, 320),
        "rain_rush": False,
        "perishable": True,
    },
    {
        "category": "Staples & Grains",
        "count": 240,
        "brands": ["Aashirvaad", "Fortune", "Daawat", "India Gate", "Tata Sampann", "Saffola"],
        "items": [
            "Chakki Fresh Atta", "Basmati Rice", "Kolam Rice", "Unpolished Toor Dal",
            "Moong Dal", "Sunflower Oil", "Cold Pressed Mustard Oil", "Poha Thick",
            "Besan Gram Flour", "Rock Salt",
        ],
        "packs": ["500g", "1kg", "2kg", "5kg"],
        "price_range": (45, 680),
        "rain_rush": False,
        "perishable": False,
    },
    {
        "category": "Beverages",
        "count": 180,
        "brands": ["Paper Boat", "Real", "Tropicana", "Coca-Cola", "Bisleri", "Raw Pressery", "Red Bull"],
        "items": [
            "Tender Coconut Water", "Aamras Mango", "Nimbu Pani", "Cold Coffee Bottle",
            "Valencia Orange Juice", "Sparkling Soda", "Ginger Ale", "Masala Chaas",
            "Mineral Water", "Electrolyte Drink",
        ],
        "packs": ["250ml", "500ml", "1L", "4x250ml"],
        "price_range": (20, 240),
        "rain_rush": False,
        "perishable": False,
    },
    {
        "category": "Instant & Frozen",
        "count": 200,
        "brands": ["Maggi", "Yippee", "MTR", "McCain", "ITC MasterChef", "Prasuma", "Knorr"],
        "items": [
            "2-Min Masala Noodles", "Hot Tomato Soup", "Manchow Cup Soup", "Classic French Fries",
            "Cheese Corn Nuggets", "Veg Momos", "Ready Poha Cup", "Paneer Tikka Bites",
            "Garlic Naan Frozen", "Sweet Corn Kernels",
        ],
        "packs": ["70g", "280g", "400g", "10 pcs"],
        "price_range": (25, 310),
        "rain_rush": True,
        "perishable": True,
    },
    {
        "category": "Personal Care",
        "count": 190,
        "brands": ["Dove", "Himalaya", "Nivea", "Colgate", "Biotique", "Dettol", "Mamaearth"],
        "items": [
            "Herbal Face Wash", "Moisture Shampoo", "Neem Bath Soap", "Total Toothpaste",
            "Hand Sanitizer", "Aloe Body Lotion", "Lip Balm", "Sunscreen SPF 50",
            "Beard Wash", "Wet Wipes",
        ],
        "packs": ["75ml", "150ml", "250ml", "3 pack"],
        "price_range": (45, 450),
        "rain_rush": False,
        "perishable": False,
    },
    {
        "category": "Household & Cleaning",
        "count": 190,
        "brands": ["Vim", "Surf Excel", "Lizol", "Harpic", "Colin", "Origami", "Scotch-Brite"],
        "items": [
            "Lemon Dishwash Gel", "Matic Liquid Detergent", "Floor Disinfectant", "Glass Cleaner",
            "Kitchen Paper Towels", "Garbage Bags", "Scrub Pad 3-Pack", "Toilet Cleaner",
            "Mosquito Liquid Refill", "Aluminium Foil",
        ],
        "packs": ["250ml", "500ml", "1L", "2 rolls"],
        "price_range": (40, 490),
        "rain_rush": False,
        "perishable": False,
    },
]

ANCHOR_BASKETS = [
    (["SKU-0001", "SKU-0161", "SKU-0401", "SKU-0561"], 0.22),
    (["SKU-0002", "SKU-0162", "SKU-0404", "SKU-0764"], 0.18),
    (["SKU-0003", "SKU-0170", "SKU-0565"], 0.15),
    (["SKU-0401", "SKU-0565", "SKU-0567", "SKU-0561"], 0.14),
    (["SKU-0161", "SKU-0166", "SKU-1241", "SKU-1421"], 0.12),
    (["SKU-1001", "SKU-1002", "SKU-1004", "SKU-0762"], 0.11),
    (["SKU-1421", "SKU-1422", "SKU-0002", "SKU-0406"], 0.08),
]


def generate_dark_stores() -> pd.DataFrame:
    rng = random.Random(42)
    rows = []
    for store_id, name, zone, lat, lon, cap in NAVI_MUMBAI_STORES:
        rows.append(
            {
                "store_id": store_id,
                "store_name": name,
                "zone": zone,
                "lat": round(lat, 6),
                "lon": round(lon, 6),
                "h3_index": latlng_to_h3(lat, lon, H3_RESOLUTION),
                "capacity_units": cap,
                "rack_count": cap // 100,
                "active_riders_target": rng.randint(5, 8),
                "manager_name": fake.name(),
            }
        )
    df = pd.DataFrame(rows)
    df.to_parquet(REFERENCE_DIR / "dark_stores.parquet", index=False)
    df.to_json(REFERENCE_DIR / "dark_stores.json", orient="records", indent=2)
    return df


def generate_product_catalogue() -> pd.DataFrame:
    rng = random.Random(42)
    rows = []
    sku_num = 1
    for spec in CATEGORY_SPECS:
        cat = spec["category"]
        brands = spec["brands"]
        items = spec["items"]
        packs = spec["packs"]
        lo, hi = spec["price_range"]
        count = spec["count"]
        for i in range(count):
            brand = brands[i % len(brands)]
            item = items[(i // len(brands)) % len(items)]
            pack = packs[(i // (len(brands) * len(items))) % len(packs)]
            variant = "" if i < len(brands) * len(items) * len(packs) else f" #{1 + (i // (len(brands) * len(items) * len(packs)))}"
            price = int(round(rng.uniform(lo, hi) / 5.0) * 5)
            sku_id = f"SKU-{sku_num:04d}"
            rows.append(
                {
                    "sku": sku_id,
                    "name": f"{brand} {item} ({pack}){variant}",
                    "category": cat,
                    "brand": brand,
                    "pack_size": pack,
                    "unit_price_inr": float(price),
                    "reorder_threshold": 12 if spec["rain_rush"] else 8,
                    "max_stock_per_store": rng.randint(55, 110) if spec["rain_rush"] else rng.randint(35, 85),
                    "is_rain_rush_item": bool(spec["rain_rush"]),
                    "perishable": bool(spec["perishable"]),
                    "popularity_weight": round(2.8 if sku_num <= 250 else rng.uniform(0.3, 1.8), 3),
                }
            )
            sku_num += 1

    assert len(rows) == 2000, f"Expected 2000 SKUs, got {len(rows)}"
    df = pd.DataFrame(rows)
    df.to_parquet(REFERENCE_DIR / "product_catalogue.parquet", index=False)
    df.to_json(REFERENCE_DIR / "product_catalogue.json", orient="records", indent=2)
    return df


def generate_order_history(stores_df: pd.DataFrame, catalogue_df: pd.DataFrame, days: int = 60) -> pd.DataFrame:
    rng = random.Random(108)
    np_rng = np.random.default_rng(108)

    sku_list = catalogue_df["sku"].tolist()
    sku_price = dict(zip(catalogue_df["sku"], catalogue_df["unit_price_inr"]))
    sku_cat = dict(zip(catalogue_df["sku"], catalogue_df["category"]))
    sku_rain = dict(zip(catalogue_df["sku"], catalogue_df["is_rain_rush_item"]))
    weights = catalogue_df["popularity_weight"].to_numpy(dtype=float)
    rain_boost = np.where(catalogue_df["is_rain_rush_item"].to_numpy(), 2.6, 0.8)

    base_probs = weights / weights.sum()
    rain_probs = (weights * rain_boost) / (weights * rain_boost).sum()

    stores = stores_df.to_dict("records")
    customers = [f"CUST-{i:05d}" for i in range(1, 5001)]
    now = datetime.now().replace(minute=0, second=0, microsecond=0)
    start_date = now - timedelta(days=days)

    festival_days = {
        5: "Ganesh Utsav",
        18: "Navratri Peak",
        31: "Diwali Prep",
        32: "Diwali",
        47: "Weekend Mega Sale",
    }

    records: List[Dict[str, Any]] = []
    order_seq = 1

    for day_idx in range(days):
        day_dt = start_date + timedelta(days=day_idx)
        is_festival = day_idx in festival_days
        festival_name = festival_days.get(day_idx, "None")
        is_weekend = day_dt.weekday() >= 5

        weather_roll = rng.random()
        if weather_roll < 0.48:
            day_weather = "clear"
        elif weather_roll < 0.72:
            day_weather = "cloudy"
        elif weather_roll < 0.89:
            day_weather = "light_rain"
        else:
            day_weather = "heavy_rain"

        for hour in range(6, 24):
            hour_mult = 1.0
            if 8 <= hour <= 10:
                hour_mult = 1.5
            elif 17 <= hour <= 21:
                hour_mult = 2.1
            elif hour >= 22:
                hour_mult = 0.7

            weather = day_weather
            if hour in (19, 20) and day_weather == "cloudy" and rng.random() < 0.4:
                weather = "heavy_rain"

            rain_mult = 1.45 if weather == "heavy_rain" else (1.2 if weather == "light_rain" else 1.0)
            fest_mult = 1.35 if is_festival else (1.15 if is_weekend else 1.0)

            n_orders = int(np_rng.poisson(lam=42 * hour_mult * rain_mult * fest_mult))
            probs = rain_probs if weather in ("light_rain", "heavy_rain") else base_probs

            for _ in range(n_orders):
                store = rng.choice(stores)
                cust_lat = store["lat"] + rng.uniform(-0.018, 0.018)
                cust_lon = store["lon"] + rng.uniform(-0.018, 0.018)
                dist_km = haversine_km(store["lat"], store["lon"], cust_lat, cust_lon)

                if rng.random() < 0.34:
                    basket_skus = list(
                        rng.choices(
                            [b[0] for b in ANCHOR_BASKETS],
                            weights=[b[1] for b in ANCHOR_BASKETS],
                            k=1,
                        )[0]
                    )
                    if rng.random() < 0.45:
                        extra = str(np_rng.choice(sku_list, p=probs))
                        if extra not in basket_skus:
                            basket_skus.append(extra)
                else:
                    k_items = rng.randint(2, 6)
                    chosen = np_rng.choice(sku_list, size=k_items, replace=False, p=probs)
                    basket_skus = [str(s) for s in chosen]

                items = []
                cart_value = 0.0
                total_qty = 0
                for s in basket_skus:
                    qty = 1 if rng.random() < 0.75 else 2
                    items.append({"sku": s, "qty": qty, "category": sku_cat[s], "price": sku_price[s]})
                    cart_value += sku_price[s] * qty
                    total_qty += qty

                store_load = min(1.0, max(0.15, (hour_mult * rain_mult) / 3.2 + rng.uniform(-0.12, 0.18)))
                free_riders = max(1, int(round(store["active_riders_target"] * (1.1 - 0.65 * store_load) + rng.uniform(-1, 1))))

                prep_min = 1.6 + 0.25 * total_qty + 1.8 * store_load
                travel_min = estimate_travel_minutes(dist_km, weather=weather, speed_kmh=24.0)
                dispatch_wait = max(0.3, 2.2 - 0.32 * free_riders + rng.gauss(0, 0.35))
                delivery_min = round(max(3.2, prep_min + travel_min + dispatch_wait), 2)

                status = "cancelled" if (delivery_min > 14.5 and rng.random() < 0.18) else "delivered"
                sla_met = status == "delivered" and delivery_min <= 10.0

                ts = day_dt + timedelta(hours=hour, minutes=rng.randint(0, 59), seconds=rng.randint(0, 59))
                records.append(
                    {
                        "order_id": f"HIST-{order_seq:07d}",
                        "customer_id": rng.choice(customers),
                        "store_id": store["store_id"],
                        "lat": round(cust_lat, 6),
                        "lon": round(cust_lon, 6),
                        "h3_index": latlng_to_h3(cust_lat, cust_lon, H3_RESOLUTION),
                        "items_json": json.dumps(items),
                        "item_count": total_qty,
                        "unique_skus": len(items),
                        "cart_value": round(cart_value, 2),
                        "order_timestamp": ts,
                        "date": ts.strftime("%Y-%m-%d"),
                        "hour": hour,
                        "day_of_week": ts.weekday(),
                        "is_weekend": is_weekend,
                        "weather": weather,
                        "is_festival": is_festival,
                        "festival_name": festival_name,
                        "distance_km": round(dist_km, 3),
                        "store_load_pct": round(store_load, 3),
                        "free_riders_nearby": free_riders,
                        "delivery_time_min": delivery_min,
                        "sla_met": sla_met,
                        "status": status,
                        "has_rain_rush_item": any(sku_rain[s] for s in basket_skus),
                    }
                )
                order_seq += 1

    df = pd.DataFrame(records)
    df.to_parquet(REFERENCE_DIR / "order_history_60d.parquet", index=False)
    return df


def main() -> None:
    print("Generating 20 Navi Mumbai dark stores...")
    stores_df = generate_dark_stores()
    print(f"  -> Saved {len(stores_df)} dark stores")

    print("Generating 2,000-SKU product catalogue...")
    catalogue_df = generate_product_catalogue()
    print(f"  -> Saved {len(catalogue_df)} SKUs")

    print("Generating 60 days of order history with weather & festival flags...")
    history_df = generate_order_history(stores_df, catalogue_df, days=60)
    print(f"  -> Saved {len(history_df):,} historical orders")


if __name__ == "__main__":
    main()
