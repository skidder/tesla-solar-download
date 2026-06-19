"""
Tesla Fleet API client — drop-in replacement for the TeslaPy surface used by
this project.

Background
----------
Tesla retired the legacy Owner API (`owner-api.teslamotors.com`) for energy
sites in mid-June 2026. All energy endpoints now return 401/403, and the old
`ownerapi` OAuth tokens are rejected by Fleet API (wrong audience claim in the
JWT). TeslaPy 2.8.0 targets the dead Owner API, so the container's poller and
daily downloader broke.

This module speaks the Fleet API instead, while exposing just enough of the
TeslaPy interface that the rest of the codebase used:

    tesla = Tesla(email, cache_file=...)
    tesla.authorized
    tesla.authorization_url()
    tesla.fetch_token(authorization_response=...)
    tesla.api('PRODUCT_LIST')['response']
    tesla.api('SITE_DATA', path_vars={'site_id': sid})['response']
    tesla.api('SITE_CONFIG', path_vars={'site_id': sid})['response']
    tesla.api('CALENDAR_HISTORY_DATA', path_vars={'site_id': sid},
              kind=..., period=..., start_date=..., end_date=..., time_zone=...)

Only the energy endpoints this project needs are mapped.

Auth model
----------
Fleet API uses standard OAuth 2.0 Authorization Code flow with a third-party
developer application:

  * TESLA_CLIENT_ID / TESLA_CLIENT_SECRET come from a developer app created at
    https://developer.tesla.com (one-time, free).
  * The user completes one interactive login to mint a user token carrying the
    `energy_device_data` scope. The refresh token is cached and used to mint
    fresh access tokens automatically thereafter.
  * Region matters: after the first token is obtained we resolve the account's
    region base URL from the /api/1/users/region endpoint and cache it.

See register_partner.py for the one-time partner-account registration that Tesla
requires before user tokens can call the API.
"""

import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Optional

# OAuth + API hosts (region-agnostic auth host; API host resolved per-account).
# OAuth host (region-agnostic). API host is resolved per-account after login.
FLEET_AUTH_HOST = "https://fleet-auth.prd.vn.cloud.tesla.com"
TOKEN_URL = FLEET_AUTH_HOST + "/oauth2/v3/token"
AUTHORIZE_URL = FLEET_AUTH_HOST + "/oauth2/v3/authorize"

# Default API base if region resolution hasn't run yet (North America / Asia-Pac).
DEFAULT_API_BASE = "https://fleet-api.prd.na.vn.cloud.tesla.com"

# Scopes required for energy-site data access.
DEFAULT_SCOPES = "openid offline_access energy_device_data"

# Default redirect URI. Tesla shows a "Page Not Found" after login; the user
# copies the resulting URL back, exactly like the old TeslaPy flow. Must match a
# redirect URI registered on the developer app.
DEFAULT_REDIRECT_URI = "https://localhost:8080/callback"

# Endpoint table: maps the TeslaPy endpoint NAMEs this project uses onto Fleet
# API request specs. {site_id} is filled from path_vars.
_ENDPOINTS = {
    "PRODUCT_LIST": {
        "method": "GET",
        "path": "/api/1/products",
    },
    "SITE_DATA": {
        "method": "GET",
        "path": "/api/1/energy_sites/{site_id}/live_status",
    },
    "SITE_CONFIG": {
        "method": "GET",
        "path": "/api/1/energy_sites/{site_id}/site_info",
    },
    "CALENDAR_HISTORY_DATA": {
        "method": "GET",
        "path": "/api/1/energy_sites/{site_id}/calendar_history",
        # kind/period/start_date/end_date/time_zone passed as query params
        "query_params": ("kind", "period", "start_date", "end_date", "time_zone"),
    },
}


class FleetAPIError(Exception):
    """Raised on a non-2xx Fleet API response."""


class Tesla:
    """Minimal Fleet API client matching the TeslaPy surface this repo uses."""

    def __init__(self, email, cache_file="cache.json", retry=2, timeout=30):
        self.email = email
        self.cache_file = cache_file
        self.retry = retry
        self.timeout = timeout

        self.client_id = os.environ.get("TESLA_CLIENT_ID", "")
        self.client_secret = os.environ.get("TESLA_CLIENT_SECRET", "")
        self.redirect_uri = os.environ.get(
            "TESLA_REDIRECT_URI", DEFAULT_REDIRECT_URI
        )
        self.scopes = os.environ.get("TESLA_SCOPES", DEFAULT_SCOPES)

        self._cache = self._load_cache()
        self._pkce_verifier = None

    # ---- cache helpers ---------------------------------------------------

    def _load_cache(self) -> dict:
        try:
            with open(self.cache_file) as f:
                data = json.load(f)
            # Cache is keyed by email to mirror TeslaPy's multi-account cache.
            return data.get(self.email, {}) if isinstance(data, dict) else {}
        except (FileNotFoundError, json.JSONDecodeError):
            return {}

    def _save_cache(self) -> None:
        # Preserve other accounts' entries if the file already exists.
        existing = {}
        try:
            with open(self.cache_file) as f:
                existing = json.load(f)
                if not isinstance(existing, dict):
                    existing = {}
        except (FileNotFoundError, json.JSONDecodeError):
            existing = {}
        existing[self.email] = self._cache
        os.makedirs(os.path.dirname(self.cache_file) or ".", exist_ok=True)
        tmp = self.cache_file + ".tmp"
        with open(tmp, "w") as f:
            json.dump(existing, f, indent=2)
        os.replace(tmp, self.cache_file)

    # ---- HTTP helper -----------------------------------------------------

    @staticmethod
    def _http(method, url, headers=None, data=None, timeout=30):
        headers = headers or {}
        body = None
        if data is not None:
            if isinstance(data, dict):
                body = urllib.parse.urlencode(data).encode()
                headers.setdefault(
                    "Content-Type", "application/x-www-form-urlencoded"
                )
            else:
                body = data
        req = urllib.request.Request(
            url, data=body, headers=headers, method=method
        )
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read().decode()
                return resp.status, (json.loads(raw) if raw else {})
        except urllib.error.HTTPError as e:
            raw = e.read().decode(errors="replace")
            try:
                parsed = json.loads(raw)
            except json.JSONDecodeError:
                parsed = {"error": raw}
            return e.code, parsed

    # ---- OAuth -----------------------------------------------------------

    @property
    def authorized(self) -> bool:
        """True if we hold a refresh token we can use to mint access tokens."""
        return bool(self._cache.get("refresh_token"))

    def authorization_url(self) -> str:
        """Build the interactive login URL (Authorization Code + PKCE)."""
        import base64
        import hashlib
        import secrets

        if not self.client_id:
            raise FleetAPIError(
                "TESLA_CLIENT_ID is not set. Create a developer app at "
                "https://developer.tesla.com and set TESLA_CLIENT_ID / "
                "TESLA_CLIENT_SECRET."
            )
        self._pkce_verifier = secrets.token_urlsafe(64)
        challenge = (
            base64.urlsafe_b64encode(
                hashlib.sha256(self._pkce_verifier.encode()).digest()
            )
            .decode()
            .rstrip("=")
        )
        self._cache["pkce_verifier"] = self._pkce_verifier
        self._save_cache()
        params = {
            "response_type": "code",
            "client_id": self.client_id,
            "redirect_uri": self.redirect_uri,
            "scope": self.scopes,
            "state": secrets.token_urlsafe(16),
            "code_challenge": challenge,
            "code_challenge_method": "S256",
        }
        return AUTHORIZE_URL + "?" + urllib.parse.urlencode(params)

    def fetch_token(self, authorization_response=None, code=None) -> None:
        """Exchange an auth code (or full redirect URL) for tokens."""
        if code is None:
            if not authorization_response:
                raise FleetAPIError("authorization_response or code required")
            parsed = urllib.parse.urlparse(authorization_response)
            qs = urllib.parse.parse_qs(parsed.query)
            if "code" not in qs:
                raise FleetAPIError(
                    "No 'code' parameter found in the pasted URL."
                )
            code = qs["code"][0]

        verifier = self._pkce_verifier or self._cache.get("pkce_verifier")
        data = {
            "grant_type": "authorization_code",
            "client_id": self.client_id,
            "client_secret": self.client_secret,
            "code": code,
            "redirect_uri": self.redirect_uri,
            "audience": DEFAULT_API_BASE,
        }
        if verifier:
            data["code_verifier"] = verifier
        status, payload = self._http(
            "POST", TOKEN_URL, data=data, timeout=self.timeout
        )
        if status != 200 or "access_token" not in payload:
            raise FleetAPIError(f"Token exchange failed ({status}): {payload}")
        self._store_token(payload)
        self._resolve_region()

    def _refresh_access_token(self) -> None:
        refresh_token = self._cache.get("refresh_token")
        if not refresh_token:
            raise FleetAPIError("No refresh token cached; re-run auth flow.")
        data = {
            "grant_type": "refresh_token",
            "client_id": self.client_id,
            "refresh_token": refresh_token,
        }
        status, payload = self._http(
            "POST", TOKEN_URL, data=data, timeout=self.timeout
        )
        if status != 200 or "access_token" not in payload:
            raise FleetAPIError(f"Token refresh failed ({status}): {payload}")
        self._store_token(payload)

    def _store_token(self, payload: dict) -> None:
        self._cache["access_token"] = payload["access_token"]
        # Tesla returns a rotated refresh token on most grants; keep the newest.
        if payload.get("refresh_token"):
            self._cache["refresh_token"] = payload["refresh_token"]
        expires_in = int(payload.get("expires_in", 28800))
        # Refresh a bit early to avoid edge-of-expiry 401s.
        self._cache["expires_at"] = int(time.time()) + expires_in - 120
        self._cache.pop("pkce_verifier", None)
        self._save_cache()

    def _valid_access_token(self) -> str:
        if not self._cache.get("access_token") or time.time() >= self._cache.get(
            "expires_at", 0
        ):
            self._refresh_access_token()
        return self._cache["access_token"]

    def _resolve_region(self) -> None:
        """Resolve and cache the account's regional API base URL."""
        token = self._valid_access_token()
        status, payload = self._http(
            "GET",
            DEFAULT_API_BASE + "/api/1/users/region",
            headers={"Authorization": f"Bearer {token}"},
            timeout=self.timeout,
        )
        if status == 200:
            base = payload.get("response", {}).get("fleet_api_base_url")
            if base:
                self._cache["api_base"] = base.rstrip("/")
                self._save_cache()

    @property
    def api_base(self) -> str:
        return self._cache.get("api_base", DEFAULT_API_BASE)

    # ---- API dispatch ----------------------------------------------------

    def api(self, name, path_vars=None, **kwargs):
        """Call a Fleet API endpoint by its TeslaPy-style NAME.

        Returns the full JSON dict (callers index ['response']).
        """
        spec = _ENDPOINTS.get(name)
        if spec is None:
            raise FleetAPIError(f"Unsupported endpoint: {name}")

        path = spec["path"]
        if path_vars:
            path = path.format(**path_vars)

        url = self.api_base + path

        query = {}
        for key in spec.get("query_params", ()):
            if key in kwargs and kwargs[key] is not None:
                query[key] = kwargs[key]
        if query:
            url += "?" + urllib.parse.urlencode(query)

        last_err = None
        for attempt in range(self.retry + 1):
            token = self._valid_access_token()
            status, payload = self._http(
                spec["method"],
                url,
                headers={
                    "Authorization": f"Bearer {token}",
                    "Accept": "application/json",
                },
                timeout=self.timeout,
            )
            if status == 200:
                return payload
            if status == 401 and attempt < self.retry:
                # Token may have just expired; force a refresh and retry.
                self._cache["expires_at"] = 0
                last_err = (status, payload)
                continue
            if status in (429, 500, 502, 503, 504) and attempt < self.retry:
                time.sleep(2 ** attempt)
                last_err = (status, payload)
                continue
            raise FleetAPIError(f"{name} failed ({status}): {payload}")
        raise FleetAPIError(f"{name} failed after retries: {last_err}")

    # ---- context manager parity with TeslaPy -----------------------------

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def close(self):
        pass
