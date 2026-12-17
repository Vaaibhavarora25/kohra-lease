"""North India winter corridor telemetry, radiation-fog classifier, and safe-zone filtering."""

from __future__ import annotations

import json
import math
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any

CORRIDORS: dict[str, dict[str, Any]] = {
    "nh44-murthal": {
        "id": "nh44-murthal",
        "name": "NH-44 Karnal-Murthal Highway",
        "short_label": "NH-44 Murthal",
        "lat": 29.0279,
        "lon": 77.0586,
        "waypoints": [[28.83, 77.12], [29.0279, 77.0586], [29.39, 76.97]],
        "nearest_dhaba": "Murthal Km 52 Safe Bay / Toll Plaza",
        "emergency_helpline": "1033 (NHAI)",
    },
    "yamuna-exp": {
        "id": "yamuna-exp",
        "name": "Yamuna Expressway (Jewar-Mathura)",
        "short_label": "Yamuna Exp",
        "lat": 28.1286,
        "lon": 77.5942,
        "waypoints": [[28.45, 77.52], [28.1286, 77.5942], [27.62, 77.72]],
        "nearest_dhaba": "Jewar Toll Plaza Safe Bay",
        "emergency_helpline": "1800-102-7777",
    },
    "nh48-gurugram": {
        "id": "nh48-gurugram",
        "name": "NH-48 Dhaula Kuan-Manesar",
        "short_label": "NH-48 Manesar",
        "lat": 28.4194,
        "lon": 76.9936,
        "waypoints": [[28.59, 77.16], [28.48, 77.06], [28.36, 76.93]],
        "nearest_dhaba": "Kherki Daula Toll Rest Point",
        "emergency_helpline": "1033 (NHAI)",
    },
    "ndls-ghaziabad": {
        "id": "ndls-ghaziabad",
        "name": "NH-9 / DME Ghaziabad-Hapur",
        "short_label": "DME Hapur",
        "lat": 28.6692,
        "lon": 77.4538,
        "waypoints": [[28.64, 77.27], [28.6692, 77.4538], [28.72, 77.75]],
        "nearest_dhaba": "Chhijarsi Toll / Hapur Bypass",
        "emergency_helpline": "112 / 1033",
    },
}

SAFE_TOLL_ZONES: list[dict[str, Any]] = [
    {"name": "Murthal Toll Plaza", "lat": 29.0620, "lon": 77.0620, "radius_m": 600},
    {"name": "Jewar Toll Plaza", "lat": 28.1490, "lon": 77.5890, "radius_m": 650},
    {"name": "Kherki Daula Toll Plaza", "lat": 28.3958, "lon": 76.9765, "radius_m": 600},
    {"name": "Chhijarsi Toll Plaza", "lat": 28.6980, "lon": 77.6190, "radius_m": 600},
]


@dataclass(frozen=True)
class FogAssessment:
    """Evaluated radiation-fog severity and adaptive dead-man lease TTL."""

    corridor_id: str
    corridor_name: str
    temperature_c: float
    dew_point_c: float
    dew_point_depression_c: float
    humidity_pct: float
    visibility_m: float
    wind_kmh: float
    risk_level: str
    recommended_lease_ttl_s: int
    telemetry_source: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "corridor_id": self.corridor_id,
            "corridor_name": self.corridor_name,
            "temperature_c": round(self.temperature_c, 2),
            "dew_point_c": round(self.dew_point_c, 2),
            "dew_point_depression_c": round(self.dew_point_depression_c, 2),
            "humidity_pct": round(self.humidity_pct, 1),
            "visibility_m": round(self.visibility_m, 1),
            "wind_kmh": round(self.wind_kmh, 1),
            "risk_level": self.risk_level,
            "recommended_lease_ttl_s": self.recommended_lease_ttl_s,
            "telemetry_source": self.telemetry_source,
        }


def haversine_meters(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Return surface distance in meters between two WGS-84 coordinates."""
    earth_r = 6_371_000.0
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlam = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2.0) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlam / 2.0) ** 2
    return 2.0 * earth_r * math.atan2(math.sqrt(a), math.sqrt(max(0.0, 1.0 - a)))


def match_safe_toll_zone(lat: float, lon: float) -> str | None:
    """Return toll-plaza name if coordinates lie inside a known safe-bay geofence."""
    for zone in SAFE_TOLL_ZONES:
        if haversine_meters(lat, lon, zone["lat"], zone["lon"]) <= zone["radius_m"]:
            return str(zone["name"])
    return None


def classify_fog_risk(
    corridor_id: str,
    temperature_c: float,
    dew_point_c: float,
    humidity_pct: float,
    visibility_m: float,
    wind_kmh: float,
    telemetry_source: str = "computed",
) -> FogAssessment:
    """Classify radiation-fog risk and return adaptive lease TTL (45s to 180s)."""
    corridor = CORRIDORS.get(corridor_id)
    corridor_name = corridor["name"] if corridor else corridor_id
    dpd = max(0.0, temperature_c - dew_point_c)

    if visibility_m <= 50.0 or (dpd <= 0.8 and humidity_pct >= 94.0 and wind_kmh <= 6.0):
        risk_level = "EXTREME_BLACKOUT"
        ttl_s = 45
    elif visibility_m <= 200.0 or (dpd <= 1.5 and humidity_pct >= 88.0 and wind_kmh <= 9.0):
        risk_level = "DENSE_FOG"
        ttl_s = 60
    elif visibility_m <= 500.0 or (dpd <= 2.5 and humidity_pct >= 80.0):
        risk_level = "HAZE"
        ttl_s = 120
    else:
        risk_level = "CLEAR"
        ttl_s = 180

    return FogAssessment(
        corridor_id=corridor_id,
        corridor_name=corridor_name,
        temperature_c=temperature_c,
        dew_point_c=dew_point_c,
        dew_point_depression_c=dpd,
        humidity_pct=humidity_pct,
        visibility_m=visibility_m,
        wind_kmh=wind_kmh,
        risk_level=risk_level,
        recommended_lease_ttl_s=ttl_s,
        telemetry_source=telemetry_source,
    )


def fetch_corridor_telemetry(
    corridor_id: str,
    simulate_blackout: bool = False,
    timeout_s: float = 2.5,
) -> FogAssessment:
    """Fetch live Open-Meteo metrics for a highway corridor or simulate fog blackout."""
    if corridor_id not in CORRIDORS:
        raise ValueError(f"Unknown corridor_id: {corridor_id}")

    corridor = CORRIDORS[corridor_id]
    if simulate_blackout:
        return classify_fog_risk(
            corridor_id=corridor_id,
            temperature_c=6.2,
            dew_point_c=5.8,
            humidity_pct=97.0,
            visibility_m=32.0,
            wind_kmh=3.2,
            telemetry_source="simulated-blackout",
        )

    url = (
        "https://api.open-meteo.com/v1/forecast"
        f"?latitude={corridor['lat']}&longitude={corridor['lon']}"
        "&current=temperature_2m,relative_humidity_2m,dew_point_2m,visibility,wind_speed_10m"
    )
    req = urllib.request.Request(url, headers={"User-Agent": "kohra-lease/0.1"})
    try:
        with urllib.request.urlopen(req, timeout=timeout_s) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
        current = payload["current"]
        return classify_fog_risk(
            corridor_id=corridor_id,
            temperature_c=float(current["temperature_2m"]),
            dew_point_c=float(current["dew_point_2m"]),
            humidity_pct=float(current["relative_humidity_2m"]),
            visibility_m=float(current["visibility"]),
            wind_kmh=float(current["wind_speed_10m"]),
            telemetry_source="open-meteo",
        )
    except (urllib.error.URLError, TimeoutError, KeyError, ValueError, json.JSONDecodeError):
        return classify_fog_risk(
            corridor_id=corridor_id,
            temperature_c=8.5,
            dew_point_c=7.4,
            humidity_pct=90.0,
            visibility_m=180.0,
            wind_kmh=5.4,
            telemetry_source="fallback-winter-baseline",
        )


def list_all_corridors(timeout_s: float = 2.0) -> list[dict[str, Any]]:
    """Return metadata and current fog assessment for every monitored NCR corridor."""
    results: list[dict[str, Any]] = []
    for cid, meta in CORRIDORS.items():
        assessment = fetch_corridor_telemetry(cid, timeout_s=timeout_s)
        entry = dict(meta)
        entry["telemetry"] = assessment.to_dict()
        results.append(entry)
    return results
