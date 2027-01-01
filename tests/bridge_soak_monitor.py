"""Read-only, bounded soak sampler for the running Windows WeComOrca Bridge.

Never logs the management token, conversation content, or individual file names.
Does not start or stop the bridge. A PID change starts an independent segment.
Usage: python tests/bridge_soak_monitor.py --out data/acceptance/soak.jsonl
"""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import time
from urllib.parse import urlsplit
from urllib.request import Request, build_opener, ProxyHandler

import psutil

METRIC_KEYS = ("pid", "version", "git_sha", "uptime_secs", "accounts_enabled",
    "accounts_connected", "accounts_reconnecting", "accounts_kicked",
    "total_reconnects", "open_runs", "in_flight_turns", "turns_total",
    "turns_succeeded", "turns_failed", "turns_cancelled", "delivery_total",
    "delivery_failed", "upload_total", "upload_failed",
    "wecom_media_upload_total", "wecom_media_upload_failed")


def size(path):
    try:
        return path.stat().st_size
    except OSError:
        return 0


def tree_size(root):
    total = count = 0
    for parent, _, files in os.walk(root, followlinks=False):
        for name in files:
            p = Path(parent) / name
            if not p.is_symlink():
                total += size(p)
                count += 1
    return total, count


def sample(root, attachment_stats):
    data = root / "data"
    row = {"ts": datetime.now(timezone.utc).isoformat(), "db_bytes": size(data / "bridge.db"),
           "wal_bytes": size(data / "bridge.db-wal"), "shm_bytes": size(data / "bridge.db-shm"),
           "disk_free_bytes": psutil.disk_usage(str(root)).free}
    if attachment_stats is not None:
        row["attachment_bytes"], row["attachment_files"] = attachment_stats
    try:
        discovery = json.loads((data / "admin.json").read_text(encoding="utf-8-sig"))
        url = discovery["url"].rstrip("/")
        endpoint = urlsplit(url)
        if endpoint.scheme != "http" or endpoint.hostname not in ("127.0.0.1", "localhost", "::1") or endpoint.username or endpoint.password:
            raise ValueError("not a loopback management endpoint")
        req = Request(url + "/api/metrics", headers={"X-Admin-Token": discovery["token"]})
        with build_opener(ProxyHandler({})).open(req, timeout=5) as response:
            metrics = json.load(response)
        row.update({k: metrics[k] for k in METRIC_KEYS if k in metrics})
        proc = psutil.Process(int(metrics["pid"]))
        if proc.name().lower() not in ("wecom-orca-bridge.exe", "wecom-orca-bridge"):
            raise ValueError("unexpected process identity")
        mem = proc.memory_info()
        row.update(status="online", process_start=proc.create_time(),
            rss_bytes=mem.rss, private_bytes=getattr(mem, "private", mem.vms),
            threads=proc.num_threads(), cpu_seconds=sum(proc.cpu_times()[:2]))
        if hasattr(proc, "num_handles"):
            row["handles"] = proc.num_handles()
    except (OSError, ValueError, KeyError, psutil.Error) as exc:
        # Exception class only: exceptions and URL headers can contain sensitive info.
        row.update(status="unavailable", error=type(exc).__name__)
    return row


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--out", required=True, type=Path)
    p.add_argument("--interval", type=float, default=60)
    p.add_argument("--samples", type=int, default=1441)
    args = p.parse_args()
    if not 1 <= args.samples <= 4321 or not 1 <= args.interval <= 3600:
        p.error("bounded sample count 1..4321 and interval 1..3600 seconds required")
    root = Path(__file__).resolve().parent.parent
    out = args.out.resolve()
    # Exclusive creation prevents overwriting a previous acceptance record.
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("x", encoding="utf8", newline="\n") as stream:
        for i in range(args.samples):
            stats = tree_size(root / "data" / "attachments") if i % 5 == 0 else None
            stream.write(json.dumps(sample(root, stats), ensure_ascii=False) + "\n")
            stream.flush()
            if i + 1 < args.samples:
                time.sleep(args.interval)


if __name__ == "__main__":
    main()
