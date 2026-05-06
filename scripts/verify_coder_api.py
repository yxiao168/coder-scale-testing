"""One-shot spike to verify the per-user-token strategy works on the target Coder cluster.

Usage:
    python scripts/verify_coder_api.py <coder_url> <admin_token> <existing_username>

Exits 0 on success, 1 on failure. Prints what it tried and what came back.
"""
import sys
import json
import urllib.request
import urllib.error


def call(method: str, url: str, token: str, body: dict | None = None) -> tuple[int, dict]:
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        url, data=data, method=method,
        headers={"Coder-Session-Token": token, "Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req) as resp:
            return resp.status, json.loads(resp.read() or b"{}")
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read() or b"{}")


def main() -> int:
    if len(sys.argv) != 4:
        print(__doc__)
        return 1
    base, admin_token, username = sys.argv[1].rstrip("/"), sys.argv[2], sys.argv[3]

    print(f"[1/3] POST {base}/api/v2/users/{username}/keys")
    status, body = call("POST", f"{base}/api/v2/users/{username}/keys", admin_token, {})
    print(f"      -> {status} {body}")
    if status != 201 or "key" not in body:
        print("FAIL: admin token cannot mint per-user keys. Per-user-token strategy is unworkable.")
        return 1
    minted = body["key"]
    key_id = minted.split("-")[0] if "-" in minted else None

    print(f"[2/3] GET  {base}/api/v2/users/me  (with minted token)")
    status, body = call("GET", f"{base}/api/v2/users/me", minted)
    print(f"      -> {status} {body.get('username', body)}")
    if status != 200:
        print("FAIL: minted token does not authenticate per-user requests.")
        return 1
    if body.get("username") != username:
        print(f"FAIL: minted token authenticates as '{body.get('username')}', not '{username}'.")
        return 1

    if key_id:
        print(f"[3/3] DELETE {base}/api/v2/users/{username}/keys/{key_id}")
        status, body = call("DELETE", f"{base}/api/v2/users/{username}/keys/{key_id}", admin_token)
        print(f"      -> {status} {body}")
        if status not in (200, 204):
            print("WARN: revocation returned non-2xx. Tokens may leak; admin can mass-cleanup later.")

    print("OK: per-user-token strategy verified end-to-end on this cluster.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
