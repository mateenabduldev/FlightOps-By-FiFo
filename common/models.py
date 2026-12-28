"""Schema validation, unit normalization, and deterministic batch ID generation."""
from __future__ import annotations

import csv
import hashlib
import io
import re
import uuid
from datetime import datetime, timezone
from fractions import Fraction
from typing import Any, Dict, List, Optional, Tuple

M_PER_SEC_TO_KMH = 3.6
METERS_TO_FEET = 3.28084
MPS_TO_FPM = 196.8504
STATUTE_MILE_TO_METERS = 1609.344

FLIGHTOPS_NAMESPACE = uuid.UUID("7f3f9a10-4b88-4c11-9d2a-f11609500001")


def deterministic_batch_id(source: str, identifier: str) -> str:
    """Generate a replay-safe UUIDv5 so re-ingesting/retrying updates one audit row."""
    return str(uuid.uuid5(FLIGHTOPS_NAMESPACE, f"{source}:{identifier}"))


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _to_float(val: Any) -> Optional[float]:
    if val is None or val == "":
        return None
    try:
        return float(val)
    except (TypeError, ValueError):
        return None


def parse_epoch_utc(val: Any) -> Optional[datetime]:
    num = _to_float(val)
    if num is None or num <= 0:
        return None
    return datetime.fromtimestamp(num, tz=timezone.utc)


def parse_visibility_meters(raw_visib: Any) -> Optional[int]:
    """Parse AviationWeather METAR visibility strings like '0.25', '10+', '1/2', '1 1/2', or numeric values."""
    if raw_visib is None:
        return None
    if isinstance(raw_visib, (int, float)):
        return max(0, int(round(float(raw_visib) * STATUTE_MILE_TO_METERS)))
    s = str(raw_visib).strip().upper()
    if not s:
        return None
    # Handle P6SM / 10+ / + suffixes
    s = re.sub(r"[^0-9./\s]", "", s).strip()
    if not s:
        return None
    try:
        if " " in s:
            parts = s.split()
            miles = float(parts[0]) + float(Fraction(parts[1]))
        elif "/" in s:
            miles = float(Fraction(s))
        else:
            miles = float(s)
    except (ValueError, ZeroDivisionError):
        return None
    return max(0, int(round(miles * STATUTE_MILE_TO_METERS)))


def derive_flight_category(visibility_m: Optional[int]) -> str:
    """Fallback flight category from visibility alone when METAR fltCat is absent."""
    if visibility_m is None:
        return "UNKNOWN"
    if visibility_m < 1609:
        return "LIFR"
    if visibility_m < 4828:
        return "IFR"
    if visibility_m <= 8047:
        return "MVFR"
    return "VFR"


def parse_opensky_payload(payload: Dict[str, Any]) -> Tuple[List[Dict[str, Any]], List[str]]:
    """Parse true OpenSky /api/states/all 17-element state vectors.

    OpenSky state vector indices (official spec):
      0: icao24, 1: callsign, 2: origin_country, 3: time_position,
      4: last_contact, 5: longitude, 6: latitude, 7: baro_altitude (m),
      8: on_ground (bool), 9: velocity (m/s), 10: true_track (deg),
      11: vertical_rate (m/s), 12: sensors, 13: geo_altitude (m)

    Note: Raises ValueError if payload envelope itself is invalid or ALL rows fail validation.
    """
    if not isinstance(payload, dict) or "states" not in payload:
        raise ValueError("Invalid OpenSky payload: missing 'states' key")
    states = payload.get("states")
    if states is None:
        return [], []
    if not isinstance(states, list):
        raise ValueError("Invalid OpenSky payload: 'states' must be a list")

    snapshot_ts = parse_epoch_utc(payload.get("time"))
    cleaned: List[Dict[str, Any]] = []
    errors: List[str] = []

    for idx, row in enumerate(states):
        if not isinstance(row, list) or len(row) < 12:
            errors.append(f"Row {idx}: expected >=12 OpenSky fields, got {len(row) if isinstance(row, list) else type(row).__name__}")
            continue

        icao24 = row[0]
        lon = _to_float(row[5])
        lat = _to_float(row[6])
        obs_time = parse_epoch_utc(row[3]) or parse_epoch_utc(row[4]) or snapshot_ts

        if not icao24 or not isinstance(icao24, str) or not re.fullmatch(r"[0-9a-fA-F]{6}", icao24.strip()):
            errors.append(f"Row {idx}: invalid icao24 '{icao24}'")
            continue
        if lat is None or lon is None or not (-90.0 <= lat <= 90.0) or not (-180.0 <= lon <= 180.0):
            errors.append(f"Row {idx}: invalid lat/lon ({lat}, {lon})")
            continue
        if obs_time is None:
            errors.append(f"Row {idx}: missing obs_time/last_contact")
            continue

        alt_m = _to_float(row[7])
        if alt_m is None and len(row) > 13:
            alt_m = _to_float(row[13])  # fallback to geo_altitude
        vel_ms = _to_float(row[9])
        heading = _to_float(row[10])
        vrate_ms = _to_float(row[11])

        cleaned.append({
            "icao24": icao24.strip().lower(),
            "callsign": str(row[1]).strip().upper() if row[1] else None,
            "origin_country": str(row[2]).strip() if row[2] else None,
            "obs_time": obs_time,
            "lat": round(lat, 6),
            "lon": round(lon, 6),
            "alt_ft": int(round(alt_m * METERS_TO_FEET)) if alt_m is not None else None,
            "on_ground": bool(row[8]) if row[8] is not None else False,
            "speed_kmh": round(vel_ms * M_PER_SEC_TO_KMH, 2) if vel_ms is not None else None,
            "heading_deg": round(heading % 360.0, 2) if heading is not None else None,
            "vert_rate_fpm": int(round(vrate_ms * MPS_TO_FPM)) if vrate_ms is not None else None,
        })

    if len(states) > 0 and len(cleaned) == 0:
        raise ValueError(f"All {len(states)} OpenSky rows failed validation: {'; '.join(errors[:3])}")
    return cleaned, errors


def parse_metar_payload(payload: Any) -> Tuple[List[Dict[str, Any]], List[str]]:
    """Parse AviationWeather JSON array (or dict wrapper) into normalized airport_weather records."""
    if isinstance(payload, dict):
        records = payload.get("data") or payload.get("metars") or ([payload] if "icaoId" in payload else None)
    else:
        records = payload
    if not isinstance(records, list):
        raise ValueError("Invalid METAR payload: expected JSON array of observations")

    cleaned: List[Dict[str, Any]] = []
    errors: List[str] = []
    for idx, rec in enumerate(records):
        if not isinstance(rec, dict):
            errors.append(f"Row {idx}: expected dict")
            continue
        icao = str(rec.get("icaoId") or "").strip().upper()
        obs_time = parse_epoch_utc(rec.get("obsTime"))
        if not re.fullmatch(r"[A-Z]{4}", icao):
            errors.append(f"Row {idx}: invalid airport ICAO '{icao}'")
            continue
        if obs_time is None:
            errors.append(f"Row {idx}: missing obsTime for {icao}")
            continue
        vis_m = parse_visibility_meters(rec.get("visib"))
        wind_kt = _to_float(rec.get("wspd"))
        temp_c = _to_float(rec.get("temp"))
        flt_cat = str(rec.get("fltCat") or "").strip().upper() or derive_flight_category(vis_m)

        cleaned.append({
            "airport_icao": icao,
            "obs_time": obs_time,
            "temp_c": round(temp_c, 2) if temp_c is not None else None,
            "visibility_m": vis_m,
            "wind_kt": int(round(wind_kt)) if wind_kt is not None else None,
            "flight_cat": flt_cat,
            "weather_code": str(rec.get("wxString") or "").strip()[:32] or None,
            "raw_ob": str(rec.get("rawOb") or "").strip() or None,
        })

    if len(records) > 0 and len(cleaned) == 0:
        raise ValueError(f"All {len(records)} METAR rows failed validation: {'; '.join(errors[:3])}")
    return cleaned, errors


def parse_airports_csv(csv_text: str) -> List[Dict[str, Any]]:
    reader = csv.DictReader(io.StringIO(csv_text))
    required = {"airport_icao", "city", "lat", "lon", "min_vis_meters", "runway_elev_ft"}
    if not reader.fieldnames or not required.issubset(set(f.strip() for f in reader.fieldnames)):
        raise ValueError(f"airports_registry.csv missing required columns: {sorted(required)}")
    rows: List[Dict[str, Any]] = []
    for idx, raw in enumerate(reader):
        icao = (raw.get("airport_icao") or "").strip().upper()
        if not re.fullmatch(r"[A-Z]{4}", icao):
            raise ValueError(f"Airports CSV row {idx}: invalid ICAO '{icao}'")
        rows.append({
            "airport_icao": icao,
            "iata_code": (raw.get("iata_code") or "").strip().upper()[:3] or None,
            "city": (raw.get("city") or "").strip(),
            "country": (raw.get("country") or "Pakistan").strip(),
            "lat": float(raw["lat"]),
            "lon": float(raw["lon"]),
            "min_vis_meters": int(raw["min_vis_meters"]),
            "runway_elev_ft": int(raw["runway_elev_ft"]),
        })
    if not rows:
        raise ValueError("airports_registry.csv contains zero rows")
    return rows


def parse_fleet_routes_csv(csv_text: str) -> List[Dict[str, Any]]:
    reader = csv.DictReader(io.StringIO(csv_text))
    required = {"callsign", "origin_iata", "dest_iata", "dest_icao"}
    if not reader.fieldnames or not required.issubset(set(f.strip() for f in reader.fieldnames)):
        raise ValueError(f"fleet_routes.csv missing required columns: {sorted(required)}")
    rows: List[Dict[str, Any]] = []
    for idx, raw in enumerate(reader):
        cs = (raw.get("callsign") or "").strip().upper()
        if not cs:
            raise ValueError(f"fleet_routes.csv row {idx}: blank callsign")
        rows.append({
            "callsign": cs,
            "origin_iata": (raw.get("origin_iata") or "").strip().upper(),
            "dest_iata": (raw.get("dest_iata") or "").strip().upper(),
            "dest_icao": (raw.get("dest_icao") or "").strip().upper() or None,
            "airline": (raw.get("airline") or "").strip() or None,
        })
    return rows
