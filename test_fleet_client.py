#!/usr/bin/env python3
"""
Unit tests for fleet_client.Tesla — the Fleet API drop-in replacement.

These mock the HTTP layer so they run with no network and no Tesla credentials.
They verify:
  * endpoint NAME -> Fleet API URL/method mapping
  * path_vars substitution and query-param passthrough
  * OAuth refresh-on-expiry and 401-retry behavior
  * cache load/save round-trip (token persistence)
  * the .authorized / .api()['response'] surface the rest of the repo relies on

Run:  python -m unittest test_fleet_client -v
"""

import json
import os
import tempfile
import time
import unittest
from unittest import mock

import fleet_client
from fleet_client import Tesla, FleetAPIError


class FleetClientTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.NamedTemporaryFile(
            mode="w", suffix=".json", delete=False
        )
        json.dump(
            {
                "solar@example.com": {
                    "access_token": "valid-token",
                    "refresh_token": "refresh-abc",
                    "expires_at": int(time.time()) + 3600,
                    "api_base": "https://fleet-api.prd.na.vn.cloud.tesla.com",
                }
            },
            self.tmp,
        )
        self.tmp.close()
        os.environ["TESLA_CLIENT_ID"] = "cid"
        os.environ["TESLA_CLIENT_SECRET"] = "csecret"

    def tearDown(self):
        os.unlink(self.tmp.name)

    def _client(self):
        return Tesla("solar@example.com", cache_file=self.tmp.name)

    def test_authorized_reads_refresh_token(self):
        self.assertTrue(self._client().authorized)

    def test_product_list_maps_to_fleet_endpoint(self):
        client = self._client()
        captured = {}

        def fake_http(method, url, headers=None, data=None, timeout=30):
            captured["method"] = method
            captured["url"] = url
            captured["auth"] = headers.get("Authorization")
            return 200, {"response": [{"energy_site_id": 123, "resource_type": "battery"}]}

        with mock.patch.object(Tesla, "_http", staticmethod(fake_http)):
            result = client.api("PRODUCT_LIST")

        self.assertEqual(captured["method"], "GET")
        self.assertTrue(captured["url"].endswith("/api/1/products"))
        self.assertEqual(captured["auth"], "Bearer valid-token")
        self.assertEqual(result["response"][0]["energy_site_id"], 123)

    def test_site_data_path_var_substitution(self):
        client = self._client()
        captured = {}

        def fake_http(method, url, headers=None, data=None, timeout=30):
            captured["url"] = url
            return 200, {"response": {"solar_power": 4200}}

        with mock.patch.object(Tesla, "_http", staticmethod(fake_http)):
            result = client.api("SITE_DATA", path_vars={"site_id": 999})

        self.assertIn("/api/1/energy_sites/999/live_status", captured["url"])
        self.assertEqual(result["response"]["solar_power"], 4200)

    def test_calendar_history_query_params(self):
        client = self._client()
        captured = {}

        def fake_http(method, url, headers=None, data=None, timeout=30):
            captured["url"] = url
            return 200, {"response": {"time_series": []}}

        with mock.patch.object(Tesla, "_http", staticmethod(fake_http)):
            client.api(
                "CALENDAR_HISTORY_DATA",
                path_vars={"site_id": 7},
                kind="energy",
                period="day",
                start_date="2026-06-19T00:00:00",
                end_date="2026-06-19T23:59:59",
                time_zone="America/Los_Angeles",
            )

        url = captured["url"]
        self.assertIn("/api/1/energy_sites/7/calendar_history", url)
        self.assertIn("kind=energy", url)
        self.assertIn("period=day", url)
        self.assertIn("time_zone=America%2FLos_Angeles", url)

    def test_refresh_on_expired_token(self):
        # Force the cached token to look expired.
        client = self._client()
        client._cache["expires_at"] = int(time.time()) - 10

        calls = []

        def fake_http(method, url, headers=None, data=None, timeout=30):
            calls.append(url)
            if url.endswith("/oauth2/v3/token"):
                return 200, {
                    "access_token": "fresh-token",
                    "refresh_token": "refresh-xyz",
                    "expires_in": 28800,
                }
            return 200, {"response": [], "_auth": headers.get("Authorization")}

        with mock.patch.object(Tesla, "_http", staticmethod(fake_http)):
            result = client.api("PRODUCT_LIST")

        # A token refresh must have happened before the API call.
        self.assertTrue(any(u.endswith("/oauth2/v3/token") for u in calls))
        self.assertEqual(result["_auth"], "Bearer fresh-token")
        # New refresh token must be persisted to cache.
        reloaded = Tesla("solar@example.com", cache_file=self.tmp.name)
        self.assertEqual(reloaded._cache["refresh_token"], "refresh-xyz")

    def test_401_triggers_one_refresh_and_retry(self):
        client = self._client()
        state = {"api_calls": 0}

        def fake_http(method, url, headers=None, data=None, timeout=30):
            if url.endswith("/oauth2/v3/token"):
                return 200, {
                    "access_token": "post-401-token",
                    "refresh_token": "r2",
                    "expires_in": 28800,
                }
            state["api_calls"] += 1
            if state["api_calls"] == 1:
                return 401, {"error": "invalid bearer token"}
            return 200, {"response": "ok"}

        with mock.patch.object(Tesla, "_http", staticmethod(fake_http)):
            result = client.api("PRODUCT_LIST")

        self.assertEqual(result["response"], "ok")
        self.assertEqual(state["api_calls"], 2)

    def test_persistent_failure_raises(self):
        client = self._client()

        def fake_http(method, url, headers=None, data=None, timeout=30):
            if url.endswith("/oauth2/v3/token"):
                return 200, {"access_token": "t", "expires_in": 100}
            return 403, {"error": "forbidden"}

        with mock.patch.object(Tesla, "_http", staticmethod(fake_http)):
            with self.assertRaises(FleetAPIError):
                client.api("PRODUCT_LIST")

    def test_unsupported_endpoint_raises(self):
        with self.assertRaises(FleetAPIError):
            self._client().api("NONEXISTENT_ENDPOINT")

    def test_authorization_url_contains_pkce_and_scope(self):
        url = self._client().authorization_url()
        self.assertIn("code_challenge=", url)
        self.assertIn("code_challenge_method=S256", url)
        self.assertIn("energy_device_data", url)
        self.assertIn("client_id=cid", url)


if __name__ == "__main__":
    unittest.main(verbosity=2)
