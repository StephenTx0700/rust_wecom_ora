#!/usr/bin/env python3
# Read-only, explicit local instance health. No token or raw response on stdout.
import argparse
import json
import re
import sys
from pathlib import Path
from urllib.error import HTTPError
from urllib.parse import urlsplit
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

LIMIT = 1024 * 1024
COUNTS = ("pid", "uptime_secs", "accounts_total", "accounts_enabled",
          "accounts_connected", "accounts_reconnecting", "accounts_kicked",
          "open_runs", "in_flight_turns")


class ProbeError(ValueError):
    # Only fixed error codes are passed to this type.
    pass


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def safe_url(value):
    u = urlsplit(value)
    if (u.scheme != "http" or u.hostname not in ("127.0.0.1", "::1")
            or u.username is not None or u.password is not None or u.port is None
            or u.query or u.fragment or u.path not in ("", "/")):
        raise ProbeError("discovery_not_literal_loopback")
    return value.rstrip("/") + "/api/metrics"


def probe(admin, config):
    if not admin.is_absolute() or not config.is_absolute():
        raise ProbeError("absolute_paths_required")
    if not admin.is_file() or admin.stat().st_size > LIMIT:
        raise ProbeError("invalid_discovery")
    d = json.loads(admin.read_text(encoding="utf-8-sig"))
    recorded = Path(d["config_path"])
    if not recorded.is_absolute() or recorded.resolve() != config.resolve():
        raise ProbeError("config_mismatch")
    token = d["token"]
    if not isinstance(token, str) or not token or not token.isascii() or not all(33 <= ord(c) <= 126 for c in token):
        raise ProbeError("invalid_discovery_token")
    if type(d.get("pid")) is not int or d["pid"] <= 0:
        raise ProbeError("invalid_discovery_pid")
    url = safe_url(d["url"])
    opener = build_opener(ProxyHandler({}), NoRedirect())
    with opener.open(Request(url, headers={"X-Admin-Token": token}, method="GET"), timeout=5) as response:
        raw = response.read(LIMIT + 1)
        if len(raw) > LIMIT:
            raise ProbeError("oversized_response")
    m = json.loads(raw)
    if m.get("ok") is not True or type(m.get("pid")) is not int or m["pid"] != d["pid"]:
        raise ProbeError("pid_mismatch_or_unhealthy")
    result = {"ok": True}
    for key in ("version", "git_sha"):
        val = m.get(key)
        if (not isinstance(val, str) or not re.fullmatch(r"[0-9A-Za-z.+_-]{1,64}", val)
                or d.get(key) != val or (key == "git_sha" and not re.fullmatch(r"[0-9a-fA-F]{7,40}", val))
                or (key == "version" and not re.fullmatch(r"\d+\.\d+\.\d+(?:[-+][0-9A-Za-z.+-]+)?", val))):
            raise ProbeError("version_or_build_mismatch")
        result[key] = val
    for key in COUNTS:
        val = m.get(key)
        if type(val) is not int or val < 0:
            raise ProbeError("invalid_metrics")
        result[key] = val
    return result


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--admin-file", required=True, type=Path)
    p.add_argument("--config", required=True, type=Path)
    a = p.parse_args()
    try:
        print(json.dumps(probe(a.admin_file, a.config)))
    except ProbeError as e:
        code = str(e)
    except HTTPError as e:
        code = "admin_auth_rejected" if e.code in (401, 403) else ("admin_redirect_rejected" if 300 <= e.code < 400 else "admin_http_error")
    except OSError:
        code = "admin_unreachable_or_discovery_unreadable"
    except (ValueError, KeyError, TypeError):
        code = "invalid_discovery_or_metrics"
    else:
        return 0
    # Do not print arbitrary exceptions, headers, URLs or raw records.
    print(json.dumps({"ok": False, "error": code, "next": "Check exact config/discovery, local endpoint and PID in Orca."}))
    return 1


if __name__ == "__main__":
    sys.exit(main())
