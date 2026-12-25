"""H3 hexagonal spatial indexing & geodesic distance helpers for Navi Mumbai."""
from __future__ import annotations

import math
from typing import List, Tuple

try:
    import h3 as _h3
except ImportError:
    _h3 = None

_HEX_SCALE = 180.0


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Compute great-circle distance in kilometers between two WGS84 coordinates."""
    r = 6371.0
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2) ** 2
    return 2.0 * r * math.atan2(math.sqrt(a), math.sqrt(1 - a))


def _cube_round(x: float, y: float, z: float) -> Tuple[int, int, int]:
    rx, ry, rz = round(x), round(y), round(z)
    x_diff, y_diff, z_diff = abs(rx - x), abs(ry - y), abs(rz - z)
    if x_diff > y_diff and x_diff > z_diff:
        rx = -ry - rz
    elif y_diff > z_diff:
        ry = -rx - rz
    else:
        rz = -rx - ry
    return int(rx), int(ry), int(rz)


def latlng_to_h3(lat: float, lon: float, res: int = 8) -> str:
    """Map latitude/longitude to an H3 hex cell ID (uses `h3` if installed, else deterministic hex grid)."""
    if _h3 is not None:
        if hasattr(_h3, "latlng_to_cell"):
            return str(_h3.latlng_to_cell(lat, lon, res))
        if hasattr(_h3, "geo_to_h3"):
            return str(_h3.geo_to_h3(lat, lon, res))

    scale = _HEX_SCALE * (2.0 ** (res - 8))
    x = (lon - 73.0) * math.cos(math.radians(19.05)) * scale
    y = (lat - 19.0) * scale
    q = math.sqrt(3) / 3.0 * x - 1.0 / 3.0 * y
    r = 2.0 / 3.0 * y
    cx, cy, cz = _cube_round(q, -q - r, r)
    packed = ((res & 0xF) << 44) | (((cx + 2048) & 0xFFFF) << 24) | (((cz + 2048) & 0xFFFF) << 8) | ((cy + 2048) & 0xFF)
    return f"8{res}{packed:013x}"[:15]


def h3_to_center(h3_index: str) -> Tuple[float, float]:
    """Return approximate center (lat, lon) for an H3 cell."""
    if _h3 is not None:
        if hasattr(_h3, "cell_to_latlng"):
            lat, lon = _h3.cell_to_latlng(h3_index)
            return float(lat), float(lon)
        if hasattr(_h3, "h3_to_geo"):
            lat, lon = _h3.h3_to_geo(h3_index)
            return float(lat), float(lon)
    return 19.05, 73.03


def estimate_travel_minutes(distance_km: float, weather: str = "clear", speed_kmh: float = 24.0) -> float:
    """Estimate last-mile rider travel minutes given distance and weather penalty."""
    weather_factor = {
        "clear": 1.0,
        "cloudy": 1.05,
        "light_rain": 1.25,
        "heavy_rain": 1.55,
    }.get(weather, 1.0)
    return (distance_km / max(speed_kmh, 8.0)) * 60.0 * weather_factor


def route_polyline(lat1: float, lon1: float, lat2: float, lon2: float, steps: int = 8) -> List[Tuple[float, float]]:
    """Return intermediate coordinates between two points for live map animation."""
    return [
        (lat1 + (lat2 - lat1) * (i / steps), lon1 + (lon2 - lon1) * (i / steps))
        for i in range(steps + 1)
    ]
