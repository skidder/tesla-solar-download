#!/usr/bin/env python3
"""
End-to-end smoke test: drives fleet_client.Tesla against a localhost mock that
emulates the Fleet API responses, exercising the exact call sequence the
live_poller and daily downloader use. No Tesla creds, no network egress.
"""
import json
import os
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

import fleet_client

SITE_ID = 313371337


class MockFleet(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def _send(self, code, obj):
        body = json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self):
        if self.path.startswith("/oauth2/v3/token"):
            self._send(200, {
                "access_token": "mock-access",
                "refresh_token": "mock-refresh",
                "expires_in": 28800,
            })
        else:
            self._send(404, {"error": "not found"})

    def do_GET(self):
        if self.path.startswith("/api/1/users/region"):
            self._send(200, {"response": {
                "region": "na",
                "fleet_api_base_url": BASE,
            }})
        elif self.path.startswith("/api/1/products"):
            self._send(200, {"response": [
                {"energy_site_id": SITE_ID, "resource_type": "battery"},
            ]})
        elif self.path.endswith("/live_status"):
            self._send(200, {"response": {
                "solar_power": 5123, "battery_power": -2200,
                "grid_power": -1800, "load_power": 1123,
                "percentage_charged": 87.4, "grid_status": "Active",
                "timestamp": "2026-06-19T13:30:00-07:00",
            }})
        elif self.path.endswith("/site_info"):
            self._send(200, {"response": {
                "installation_time_zone": "America/Los_Angeles",
                "installation_date": "2025-11-01T00:00:00-07:00",
            }})
        elif "/calendar_history" in self.path:
            self._send(200, {"response": {"time_series": [
                {"timestamp": "2026-06-19T00:00:00-07:00",
                 "solar_energy_exported": 31200,
                 "grid_energy_imported": 1500,
                 "grid_energy_exported_from_solar": 8000,
                 "battery_energy_exported": 4200,
                 "battery_energy_imported_from_solar": 5000,
                 "consumer_energy_imported_from_solar": 18000},
            ]}})
        else:
            self._send(404, {"error": "not found"})


httpd = HTTPServer(("127.0.0.1", 0), MockFleet)
PORT = httpd.server_address[1]
BASE = f"http://127.0.0.1:{PORT}"
threading.Thread(target=httpd.serve_forever, daemon=True).start()
time.sleep(0.2)

# Point the client at the mock by pre-seeding the cache with our api_base and a
# valid token, and overriding the OAuth/region hosts.
fleet_client.FLEET_AUTH_HOST = BASE
fleet_client.TOKEN_URL = BASE + "/oauth2/v3/token"
fleet_client.DEFAULT_API_BASE = BASE

tmp = tempfile.NamedTemporaryFile(mode="w", suffix=".json", delete=False)
json.dump({"e@x.com": {
    "access_token": "mock-access",
    "refresh_token": "mock-refresh",
    "expires_at": int(time.time()) + 3600,
    "api_base": BASE,
}}, tmp)
tmp.close()

os.environ["TESLA_CLIENT_ID"] = "cid"
os.environ["TESLA_CLIENT_SECRET"] = "csecret"

tesla = fleet_client.Tesla("e@x.com", cache_file=tmp.name)
assert tesla.authorized, "should be authorized from cache"

# 1. PRODUCT_LIST (live_poller.get_site_ids)
sites = []
for product in tesla.api("PRODUCT_LIST")["response"]:
    if product.get("resource_type") in ("battery", "solar"):
        sites.append(product["energy_site_id"])
assert sites == [SITE_ID], sites
print("PRODUCT_LIST -> site", sites[0])

# 2. SITE_DATA (live_poller.poll_live_status)
live = tesla.api("SITE_DATA", path_vars={"site_id": SITE_ID})["response"]
assert live["solar_power"] == 5123
print(f"SITE_DATA -> solar={live['solar_power']}W "
      f"batt={live['battery_power']}W soe={live['percentage_charged']}%")

# 3. SITE_CONFIG (poll_energy_today / _download_*)
cfg = tesla.api("SITE_CONFIG", path_vars={"site_id": SITE_ID})["response"]
assert cfg["installation_time_zone"] == "America/Los_Angeles"
print("SITE_CONFIG -> tz", cfg["installation_time_zone"])

# 4. CALENDAR_HISTORY_DATA (energy totals + daily download)
hist = tesla.api(
    "CALENDAR_HISTORY_DATA", path_vars={"site_id": SITE_ID},
    kind="energy", period="day",
    start_date="2026-06-19T00:00:00", end_date="2026-06-19T23:59:59",
    time_zone="America/Los_Angeles",
)["response"]
assert hist["time_series"][0]["solar_energy_exported"] == 31200
print("CALENDAR_HISTORY_DATA -> solar_exported_today",
      hist["time_series"][0]["solar_energy_exported"], "Wh")

os.unlink(tmp.name)
httpd.shutdown()
print("\nE2E OK: full live_poller + daily-download call sequence works against Fleet API shape")
