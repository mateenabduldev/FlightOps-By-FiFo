import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from common.geo import (
    circular_heading_delta,
    compute_eta_minutes,
    detect_holding_pattern,
    evaluate_operational_risk,
    find_nearest_airport,
    haversine_km,
)
from common.models import (
    deterministic_batch_id,
    parse_airports_csv,
    parse_fleet_routes_csv,
    parse_metar_payload,
    parse_opensky_payload,
    parse_visibility_meters,
)
from common.sim_data import generate_metar_sim_payload, generate_opensky_sim_payload


AIRPORTS = {
    "OPLA": {"lat": 31.5216, "lon": 74.4036, "min_vis_meters": 800},
    "OPIS": {"lat": 33.5605, "lon": 72.8526, "min_vis_meters": 800},
    "OPKC": {"lat": 24.9065, "lon": 67.1608, "min_vis_meters": 800},
}


class TestModelsAndParsing(unittest.TestCase):
    def test_opensky_true_17_element_vector(self):
        payload = generate_opensky_sim_payload(now_ts=1733598000)
        flights, errors = parse_opensky_payload(payload)
        self.assertEqual(errors, [])
        self.assertEqual(len(flights), 11)
        f0 = flights[0]
        self.assertEqual(f0["icao24"], "76aa01")
        self.assertEqual(f0["callsign"], "PIA302")
        self.assertTrue(23.0 < f0["lat"] < 38.0)
        self.assertTrue(60.0 < f0["lon"] < 78.0)
        self.assertGreater(f0["speed_kmh"], 0)
        self.assertGreater(f0["alt_ft"], 0)

    def test_opensky_rejects_short_proposal_style_row(self):
        bad_payload = {
            "time": 1733598000,
            "states": [["76aa01", "PIA302", "Pakistan", 1733597998, 74.31, 31.48, 2500.5, False, 128.4, 45.0, -3.2]],
        }
        with self.assertRaises(ValueError):
            parse_opensky_payload(bad_payload)

    def test_opensky_partial_invalid_rows_filtered(self):
        good = ["76aa01", "PIA302  ", "Pakistan", 1733597998, 1733597999, 74.31, 31.48, 2500.5, False, 128.4, 45.0, -3.2, None, 2520.0]
        bad = [None, "BAD", "Pakistan", 1733597998, 1733597999, "bad", 31.48, 2500.5, False, 128.4, 45.0, -3.2]
        flights, errors = parse_opensky_payload({"time": 1733598000, "states": [good, bad]})
        self.assertEqual(len(flights), 1)
        self.assertEqual(len(errors), 1)

    def test_metar_visibility_parsing(self):
        self.assertEqual(parse_visibility_meters("0.25"), 402)
        self.assertEqual(parse_visibility_meters("10+"), 16093)
        self.assertEqual(parse_visibility_meters("1/2"), 805)
        self.assertEqual(parse_visibility_meters("1 1/2"), 2414)
        self.assertEqual(parse_visibility_meters(2.5), 4023)
        self.assertIsNone(parse_visibility_meters(None))

    def test_metar_sim_payload(self):
        rows, errors = parse_metar_payload(generate_metar_sim_payload(now_ts=1733598000))
        self.assertEqual(errors, [])
        self.assertEqual(len(rows), 3)
        opla = next(r for r in rows if r["airport_icao"] == "OPLA")
        self.assertEqual(opla["visibility_m"], 402)
        self.assertEqual(opla["flight_cat"], "LIFR")

    def test_deterministic_batch_id(self):
        b1 = deterministic_batch_id("opensky", "1733598000:abcd")
        b2 = deterministic_batch_id("opensky", "1733598000:abcd")
        b3 = deterministic_batch_id("opensky", "1733598120:abcd")
        self.assertEqual(b1, b2)
        self.assertNotEqual(b1, b3)

    def test_csv_parsers(self):
        ap_csv = "airport_icao,iata_code,city,country,lat,lon,min_vis_meters,runway_elev_ft\nOPLA,LHE,Lahore,Pakistan,31.5216,74.4036,800,712\n"
        aps = parse_airports_csv(ap_csv)
        self.assertEqual(aps[0]["airport_icao"], "OPLA")
        rt_csv = "callsign,origin_iata,dest_iata,dest_icao,airline\nPIA302,KHI,LHE,OPLA,PIA\n"
        rts = parse_fleet_routes_csv(rt_csv)
        self.assertEqual(rts[0]["origin_iata"], "KHI")


class TestGeoAndHolding(unittest.TestCase):
    def test_haversine_lahore_to_islamabad(self):
        d = haversine_km(31.5216, 74.4036, 33.5605, 72.8526)
        self.assertTrue(260 < d < 280, f"Unexpected distance: {d}")

    def test_nearest_airport_and_preferred(self):
        icao, dist = find_nearest_airport(31.48, 74.31, AIRPORTS)
        self.assertEqual(icao, "OPLA")
        self.assertLess(dist, 15)
        icao2, dist2 = find_nearest_airport(31.48, 74.31, AIRPORTS, preferred_icao="OPIS")
        self.assertEqual(icao2, "OPIS")
        self.assertGreater(dist2, 200)

    def test_eta_guards_ground_and_slow(self):
        self.assertIsNone(compute_eta_minutes(10.0, 400.0, True))
        self.assertIsNone(compute_eta_minutes(10.0, 0.0, False))
        self.assertIsNone(compute_eta_minutes(10.0, 50.0, False))
        self.assertEqual(compute_eta_minutes(100.0, 600.0, False), 10.0)

    def test_circular_heading_wraparound(self):
        self.assertAlmostEqual(circular_heading_delta(350.0, 10.0), 20.0)
        self.assertAlmostEqual(circular_heading_delta(10.0, 350.0), 20.0)
        self.assertAlmostEqual(circular_heading_delta(0.0, 180.0), 180.0)

    def test_holding_pattern_detected_on_orbit(self):
        history = [
            {"ts": 1000, "heading_deg": 350.0, "dist_km": 32.0},
            {"ts": 1120, "heading_deg": 40.0, "dist_km": 31.8},
        ]
        holding, reason = detect_holding_pattern(
            on_ground=False, alt_ft=8200, dist_km=32.1,
            current_heading=100.0, current_ts=1240, history=history,
        )
        self.assertTrue(holding)
        self.assertIn("Orbiting", reason)

    def test_holding_not_flagged_on_cruise_or_ground(self):
        history = [{"ts": 1000, "heading_deg": 40.0, "dist_km": 30.0}]
        h1, _ = detect_holding_pattern(on_ground=True, alt_ft=712, dist_km=0.5, current_heading=180.0, current_ts=1240, history=history)
        h2, _ = detect_holding_pattern(on_ground=False, alt_ft=31000, dist_km=25.0, current_heading=180.0, current_ts=1240, history=history)
        self.assertFalse(h1)
        self.assertFalse(h2)

    def test_operational_risk_levels(self):
        self.assertEqual(
            evaluate_operational_risk(is_holding=True, dist_km=32.0, alt_ft=8200, on_ground=False, visibility_m=402, min_vis_meters=800, flight_cat="LIFR"),
            "HIGH",
        )
        self.assertEqual(
            evaluate_operational_risk(is_holding=True, dist_km=32.0, alt_ft=8200, on_ground=False, visibility_m=16093, min_vis_meters=800, flight_cat="VFR"),
            "MEDIUM",
        )
        self.assertEqual(
            evaluate_operational_risk(is_holding=False, dist_km=140.0, alt_ft=24000, on_ground=False, visibility_m=16093, min_vis_meters=800, flight_cat="VFR"),
            "LOW",
        )


if __name__ == "__main__":
    unittest.main()
