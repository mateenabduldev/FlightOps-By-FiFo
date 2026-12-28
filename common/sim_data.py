"""Realistic Pakistani airspace ADS-B & METAR simulator for offline/rate-limited viva demos."""
from __future__ import annotations

import math
import time
from typing import Any, Dict, List

# Base fleet trajectories around OPLA (Lahore), OPIS (Islamabad), OPKC (Karachi)
_FLEET = [
    # Holding pattern flights near OPLA (smog-affected!)
    {"icao24": "76aa01", "callsign": "PIA302", "country": "Pakistan", "lat": 31.32, "lon": 74.18, "alt_m": 2500.0, "vel_ms": 128.0, "hdg": 45.0, "vr": -0.5, "orbit_center": (31.34, 74.20), "orbit_r_deg": 0.14},
    {"icao24": "76aa04", "callsign": "QTR620", "country": "Qatar",    "lat": 31.78, "lon": 74.12, "alt_m": 3400.0, "vel_ms": 141.0, "hdg": 135.0, "vr": 0.0, "orbit_center": (31.76, 74.10), "orbit_r_deg": 0.12},
    # Inbound approaches to OPLA
    {"icao24": "8961b2", "callsign": "UAE622", "country": "United Arab Emirates", "lat": 31.02, "lon": 73.78, "alt_m": 4420.0, "vel_ms": 189.0, "hdg": 52.0, "vr": -4.2, "target": (31.5216, 74.4036)},
    {"icao24": "76bb10", "callsign": "ABQ410", "country": "Pakistan", "lat": 32.55, "lon": 73.50, "alt_m": 6400.0, "vel_ms": 205.0, "hdg": 144.0, "vr": -3.1, "target": (31.5216, 74.4036)},
    {"icao24": "7100c4", "callsign": "SVA734", "country": "Saudi Arabia", "lat": 30.85, "lon": 73.10, "alt_m": 8200.0, "vel_ms": 222.0, "hdg": 64.0, "vr": -1.5, "target": (31.5216, 74.4036)},
    {"icao24": "76cf22", "callsign": "SIA452", "country": "Singapore", "lat": 31.18, "lon": 75.05, "alt_m": 5100.0, "vel_ms": 192.0, "hdg": 298.0, "vr": -3.0, "target": (31.5216, 74.4036)},
    # Islamabad (OPIS)
    {"icao24": "76aa18", "callsign": "PIA204", "country": "Pakistan", "lat": 33.12, "lon": 72.30, "alt_m": 5800.0, "vel_ms": 198.0, "hdg": 48.0, "vr": -2.5, "target": (33.5605, 72.8526)},
    {"icao24": "8962e1", "callsign": "ETD242", "country": "United Arab Emirates", "lat": 33.80, "lon": 71.90, "alt_m": 7100.0, "vel_ms": 215.0, "hdg": 106.0, "vr": -1.8, "target": (33.5605, 72.8526)},
    # Karachi (OPKC)
    {"icao24": "76dd05", "callsign": "FPA112", "country": "Pakistan", "lat": 25.45, "lon": 67.62, "alt_m": 4900.0, "vel_ms": 182.0, "hdg": 224.0, "vr": -3.8, "target": (24.9065, 67.1608)},
    {"icao24": "76aa08", "callsign": "PIA308", "country": "Pakistan", "lat": 26.20, "lon": 68.10, "alt_m": 9200.0, "vel_ms": 230.0, "hdg": 214.0, "vr": -1.2, "target": (24.9065, 67.1608)},
    # Grounded aircraft at Lahore (tests on_ground guard!)
    {"icao24": "76aa99", "callsign": "PIA901", "country": "Pakistan", "lat": 31.5220, "lon": 74.4040, "alt_m": 217.0, "vel_ms": 5.0, "hdg": 180.0, "vr": 0.0, "on_ground": True},
]


def generate_opensky_sim_payload(now_ts: int | None = None) -> Dict[str, Any]:
    ts = int(now_ts or time.time())
    states: List[List[Any]] = []

    for idx, f in enumerate(_FLEET):
        if f.get("on_ground"):
            lat, lon, hdg = f["lat"], f["lon"], f["hdg"]
            alt_m, vel_ms, vr = f["alt_m"], f["vel_ms"], f["vr"]
        elif "orbit_center" in f:
            # Continuous racetrack orbit (~120 deg per 120s cycle)
            angle = ((ts / 60.0) * 1.15 + idx * 1.8) % (2 * math.pi)
            clat, clon = f["orbit_center"]
            r = f["orbit_r_deg"]
            lat = clat + r * math.sin(angle)
            lon = clon + r * math.cos(angle)
            # Tangent heading perpendicular to radius vector
            hdg = (math.degrees(math.atan2(-math.sin(angle), math.cos(angle))) + 360.0) % 360.0
            alt_m = f["alt_m"] + 90.0 * math.sin(angle * 2)
            vel_ms = f["vel_ms"] + 6.0 * math.cos(angle)
            vr = round(2.5 * math.cos(angle * 2), 1)
        else:
            # Smooth oscillating inbound corridor so demo stays alive indefinitely
            tlat, tlon = f["target"]
            phase = ((ts + idx * 75) % 900) / 900.0  # 15 min approach cycle
            frac = 0.20 + 0.80 * (1.0 - phase)
            lat = tlat + (f["lat"] - tlat) * frac
            lon = tlon + (f["lon"] - tlon) * frac
            hdg = (f["hdg"] + 3.0 * math.sin(ts / 90.0 + idx)) % 360.0
            alt_m = max(1200.0, f["alt_m"] * (0.4 + 0.6 * frac))
            vel_ms = f["vel_ms"] * (0.78 + 0.22 * frac)
            vr = f["vr"]

        # True 17-element OpenSky state vector format
        states.append([
            f["icao24"],
            f["callsign"].ljust(8),
            f["country"],
            ts - (idx % 5),   # time_position
            ts,               # last_contact
            round(lon, 5),    # index 5: longitude
            round(lat, 5),    # index 6: latitude
            round(alt_m, 1),  # index 7: baro_altitude (m)
            bool(f.get("on_ground", False)),  # index 8: on_ground
            round(vel_ms, 1), # index 9: velocity (m/s)
            round(hdg, 1),    # index 10: true_track (deg)
            round(vr, 1),     # index 11: vertical_rate (m/s)
            None,             # index 12: sensors
            round(alt_m + 35.0, 1),  # index 13: geo_altitude (m)
            "1200",           # index 14: squawk
            False,            # index 15: spi
            0,                # index 16: position_source
        ])
    return {"time": ts, "states": states}


def generate_metar_sim_payload(now_ts: int | None = None) -> List[Dict[str, Any]]:
    ts = int(now_ts or time.time())
    # Authentic winter Lahore dense fog/smog scenario (OPLA < 800m minimum -> LIFR)
    return [
        {
            "icaoId": "OPLA",
            "obsTime": ts,
            "temp": 13,
            "visib": "0.25",
            "wspd": 6,
            "wxString": "FG",
            "fltCat": "LIFR",
            "rawOb": "METAR OPLA SIM 13/13 Q1018 FG VIS 0.25SM",
        },
        {
            "icaoId": "OPIS",
            "obsTime": ts,
            "temp": 10,
            "visib": "2.5",
            "wspd": 8,
            "wxString": "HZ",
            "fltCat": "IFR",
            "rawOb": "METAR OPIS SIM 10/07 Q1020 HZ VIS 2.5SM",
        },
        {
            "icaoId": "OPKC",
            "obsTime": ts,
            "temp": 24,
            "visib": "10+",
            "wspd": 12,
            "wxString": "",
            "fltCat": "VFR",
            "rawOb": "METAR OPKC SIM 24/14 Q1014 SKC VIS 10+SM",
        },
    ]
