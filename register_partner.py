#!/usr/bin/env python3
"""
One-time Tesla Fleet API partner registration.

Tesla requires every third-party application to register its *partner account*
with each region it will call, AFTER hosting a public key but BEFORE any user
token can successfully hit the API. This is separate from the per-user OAuth
login.

Prerequisites
-------------
1. Create a developer application at https://developer.tesla.com
   - Note the Client ID and Client Secret.
   - Register an "Allowed Origin" and a redirect URI.
   - Request the `energy_device_data` scope.

2. Host your application's public key at:
     https://<your-domain>/.well-known/appspecific/com.tesla.3p.public-key.pem
   (Any static host works: Cloudflare Pages, GitHub Pages, S3, nginx.)
   Generate the key pair with:
     openssl ecparam -name prime256v1 -genkey -noout -out private-key.pem
     openssl ec -in private-key.pem -pubout -out public-key.pem
   Publish public-key.pem at the path above.

Usage
-----
    export TESLA_CLIENT_ID=...
    export TESLA_CLIENT_SECRET=...
    export TESLA_DOMAIN=your-domain.com      # the domain hosting the public key
    python register_partner.py

This obtains a partner (client-credentials) token and POSTs the registration to
each regional base. Run once. Safe to re-run (idempotent).
"""

import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request

AUTH_TOKEN_URL = "https://fleet-auth.prd.vn.cloud.tesla.com/oauth2/v3/token"
AUDIENCE = "https://fleet-api.prd.na.vn.cloud.tesla.com"
PARTNER_SCOPES = "openid energy_device_data offline_access"


def _post(url, headers=None, data=None):
    headers = headers or {}
    if isinstance(data, dict):
        body = urllib.parse.urlencode(data).encode()
        headers.setdefault("Content-Type", "application/x-www-form-urlencoded")
    elif isinstance(data, (bytes, bytearray)):
        body = data
    else:
        body = None
    req = urllib.request.Request(url, data=body, headers=headers, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            raw = resp.read().decode()
            return resp.status, (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as e:
        raw = e.read().decode(errors="replace")
        try:
            return e.code, json.loads(raw)
        except json.JSONDecodeError:
            return e.code, {"error": raw}


def main():
    client_id = os.environ.get("TESLA_CLIENT_ID", "")
    client_secret = os.environ.get("TESLA_CLIENT_SECRET", "")
    domain = os.environ.get("TESLA_DOMAIN", "")

    missing = [
        n
        for n, v in (
            ("TESLA_CLIENT_ID", client_id),
            ("TESLA_CLIENT_SECRET", client_secret),
            ("TESLA_DOMAIN", domain),
        )
        if not v
    ]
    if missing:
        print(f"ERROR: missing env vars: {', '.join(missing)}", file=sys.stderr)
        return 1

    # 1. Partner (client-credentials) token.
    print("Requesting partner token...")
    status, payload = _post(
        AUTH_TOKEN_URL,
        data={
            "grant_type": "client_credentials",
            "client_id": client_id,
            "client_secret": client_secret,
            "scope": PARTNER_SCOPES,
            "audience": AUDIENCE,
        },
    )
    if status != 200 or "access_token" not in payload:
        print(f"ERROR: partner token failed ({status}): {payload}", file=sys.stderr)
        return 1
    token = payload["access_token"]
    print("  ok")

    # 2. Register the partner account for the region.
    print(f"Registering domain '{domain}' with {AUDIENCE} ...")
    status, payload = _post(
        AUDIENCE + "/api/1/partner_accounts",
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        },
        data=json.dumps({"domain": domain}).encode(),
    )
    if status in (200, 201):
        print("  registration ok:", json.dumps(payload.get("response", payload)))
        print("\nDone. You can now run the interactive user auth flow:")
        print("  docker compose run --rm -it tesla-solar auth")
        return 0
    print(f"ERROR: registration failed ({status}): {payload}", file=sys.stderr)
    if status == 412:
        print(
            "\nHTTP 412 usually means the public key is not reachable at:\n"
            f"  https://{domain}/.well-known/appspecific/"
            "com.tesla.3p.public-key.pem\n"
            "Verify it is served over HTTPS with a valid certificate.",
            file=sys.stderr,
        )
    return 1


if __name__ == "__main__":
    sys.exit(main())
