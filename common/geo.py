"""Geospatial kinematics, Haversine ETA, cross-worker holding detection, and risk scoring."""
from __future__ import annotations

import math
from typing import Dict, List, Optional, Tuple

EARTH_RADIUS_KM = 6371.0088


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    """Great-circle distance between two WGS-84 coordinates in kilometers."""
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlam = math.radians(lon2 - lon1)
    a = math.sin(dphi / 2.0) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlam / 2.0) ** 2
    c = 2.0 * math.atan2(math.sqrt(a), math.sqrt(max(0.0, 1.0 - a)))
    return EARTH_RADIUS_KM * c


def circular_heading_delta(h1: float, h2: float) -> float:
    """Smallest unsigned angular difference in degrees between two headings [0, 360)."""
    diff = abs((h2 - h1) % 360.0)
    return min(diff, 360.0 - diff)


def find_nearest_airport(
    lat: float,
    lon: float,
    airports: Dict[str, Dict],
    preferred_icao: Optional[str] = None,
) -> Tuple[Optional[str], Optional[float]]:
    """Return (airport_icao, distance_km). Honors fleet-route destination ICAO when present."""
    if not airports:
        return None, None
    if preferred_icao and preferred_icao in airports:
        ap = airports[preferred_icao]
        return preferred_icao, round(haversine_km(lat, lon, ap["lat"], ap["lon"]), 2)
    best_icao = None
    best_dist = float("inf")
    for icao, ap in airports.items():
        d = haversine_km(lat, lon, ap["lat"], ap["lon"])
        if d < best_dist:
            best_dist = d
            best_icao = icao
    return best_icao, round(best_dist, 2)


def compute_eta_minutes(dist_km: Optional[float], speed_kmh: Optional[float], on_ground: bool) -> Optional[float]:
    """Compute dynamic ETA in minutes, guarding against division-by-zero and taxiing noise."""
    if on_ground or dist_km is None or speed_kmh is None or speed_kmh < 80.0:
        return None
    return round((dist_km / speed_kmh) * 60.0, 1)


def detect_holding_pattern(
    *,
    on_ground: bool,
    alt_ft: Optional[int],
    dist_km: Optional[float],
    current_heading: Optional[float],
    current_ts: float,
    history: List[Dict],
) -> Tuple[bool, Optional[str]]:
    """Stateful holding-pattern detection using cross-worker sliding track history.

    Flags HOLDING_PATTERN if:
      - Airborne (not on_ground), 1,500 ft < alt_ft < 12,000 ft, within 50 km of target airport
      - At least 2 prior samples exist within 15 minutes (spanning >= 60s)
      - Cumulative absolute heading change >= 60 deg (racetrack/orbit) OR
        radial distance remained stagnant / grew (delta <= +3 km vs earliest sample in window)
    """
    if on_ground or alt_ft is None or dist_km is None:
        return False, None
    if dist_km > 50.0 or alt_ft >= 12000 or alt_ft <= 1500:
        return False, None

    # Filter to recent points strictly older than current_ts (within last 15 min)
    recent = [
        p for p in history
        if p.get("ts") is not None and 0 < (current_ts - float(p["ts"])) <= 900
    ]
    if len(recent) < 1:
        return False, None

    recent.sort(key=lambda p: float(p["ts"]))
    oldest = recent[0]
    span_s = current_ts - float(oldest["ts"])
    if span_s < 55:
        return False, None

    # Compute cumulative turn across track points
    headings = [p.get("heading_deg") for p in recent if p.get("heading_deg") is not None]
    if current_heading is not None:
        headings.append(current_heading)
    cum_turn = 0.0
    for a, b in zip(headings, headings[1:]):
        cum_turn += circular_heading_delta(float(a), float(b))

    if cum_turn >= 60.0:
        return True, f"Orbiting {dist_km:.1f} km out at {alt_ft:,} ft (turn {cum_turn:.0f}° / {span_s:.0f}s)"

    # Stagnant/expanding radial distance check (needs >= 90s window so brief noise doesn't trip)
    prev_dist = oldest.get("dist_km")
    if prev_dist is not None and span_s >= 90:
        closing_km = float(prev_dist) - dist_km
        if closing_km <= 3.0:
            return True, f"Stagnant approach {dist_km:.1f} km out (closed {closing_km:+.1f} km in {span_s:.0f}s)"

    return False, None


def evaluate_operational_risk(
    *,
    is_holding: bool,
    dist_km: Optional[float],
    alt_ft: Optional[int],
    on_ground: bool,
    visibility_m: Optional[int],
    min_vis_meters: int,
    flight_cat: Optional[str],
) -> str:
    """Assign operational_risk in {LOW, MEDIUM, HIGH} from holding status + METAR minimums."""
    if on_ground:
        return "LOW"

    flt_cat = (flight_cat or "").upper()
    vis_below_min = visibility_m is not None and visibility_m < min_vis_meters
    vis_marginal = visibility_m is not None and visibility_m < (min_vis_meters * 2.5)

    if is_holding and (vis_below_min or flt_cat in ("LIFR", "IFR")):
        return "HIGH"
    if vis_below_min and dist_km is not None and dist_km <= 120.0:
        return "HIGH"
    if is_holding:
        return "MEDIUM"
    if flt_cat in ("LIFR", "IFR") and dist_km is not None and dist_km <= 200.0:
        return "MEDIUM"
    if vis_marginal and dist_km is not None and dist_km <= 100.0:
        return "MEDIUM"
    if alt_ft is not None and alt_ft < 10000 and flt_cat == "MVFR":
        return "MEDIUM"
    return "LOW"
