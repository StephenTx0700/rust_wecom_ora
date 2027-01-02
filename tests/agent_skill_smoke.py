#!/usr/bin/env python3
"""Exercise the shipped installer and probe on disposable paths and a loopback mock."""
import hashlib
import json
import os
import subprocess
import sys
import tempfile
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SKILL = ROOT / "skills/wecom-orca"
TOKEN = "synthetic-admin-token"


def command(script, *args, env=None):
    return subprocess.run([sys.executable, str(SKILL / "scripts" / script), *map(str, args)],
                          capture_output=True, text=True, timeout=15, env=env)


class Server(BaseHTTPRequestHandler):
    mode = "ok"
    seen = 0

    def log_message(self, *args):
        pass

    def do_GET(self):
        type(self).seen += 1
        assert self.path == "/api/metrics" and self.headers["X-Admin-Token"] == TOKEN
        if self.mode == "redirect":
            self.send_response(302)
            self.send_header("Location", "http://192.1.0.1:80/leak")
            self.end_headers()
            return
        payload = {
            "ok": True, "pid": 1234 if self.mode == "ok" else 4321,
            "version": "1.0.0", "git_sha": "abcdef0", "uptime_secs": 12,
            "accounts_total": 2, "accounts_enabled": 1, "accounts_connected": 1,
            "accounts_reconnecting": 0, "accounts_kicked": 0,
            "open_runs": 0, "in_flight_turns": 0, "private": TOKEN,
        }
        data = json.dumps(payload).encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


def main():
    with tempfile.TemporaryDirectory(prefix="wecom-skill-test-") as tmp:
        base = Path(tmp)
        for agent, directory in (("codex", ".agents"), ("cursor", ".cursor"), ("grok-build", ".cursor"),
                                 ("claude", ".claude"), ("gemini", ".gemini"), ("opencode", ".agents"),
                                 ("codebuddy", ".codebuddy"), ("trae", ".trae"),
                                 ("qoder", ".qoder"), ("qoder-cn", ".qoder"), ("universal", ".agents")):
            project = base / agent
            project.mkdir()
            result = command("install.py", "--agent", agent, "--project", project)
            assert result.returncode == 0, result.stderr
            dest = project / directory / "skills/wecom-orca"
            assert (dest / "SKILL.md").read_bytes() == (SKILL / "SKILL.md").read_bytes()
            assert (dest / "references/setup.md").is_file()
            assert (dest / "references/directories.md").read_bytes() == (SKILL / "references/directories.md").read_bytes()
            assert command("install.py", "--agent", agent, "--project", project).returncode == 0
            (dest / "SKILL.md").write_text("user changes")
            assert command("install.py", "--agent", agent, "--project", project).returncode != 0
            assert (dest / "SKILL.md").read_text() == "user changes"
        fake_home = base / "home"
        fake_home.mkdir()
        env = {**os.environ, "HOME": str(fake_home), "USERPROFILE": str(fake_home)}
        assert command("install.py", "--agent", "codex", "--user", env=env).returncode == 0
        assert (fake_home / ".agents/skills/wecom-orca/SKILL.md").is_file()
        profile = base / "hermes-profile"
        env["HERMES_HOME"] = str(profile)
        assert command("install.py", "--agent", "hermes", "--user", env=env).returncode != 0
        profile.mkdir()
        assert command("install.py", "--agent", "hermes", "--project", profile, env=env).returncode != 0
        assert command("install.py", "--agent", "hermes", "--user", env=env).returncode == 0
        assert (profile / "skills/wecom-orca/SKILL.md").is_file()
        # Exact asset name/digest and duplicated entries are rejected.
        asset = base / "wecom-test.zip"
        asset.write_bytes(b"release fixture")
        sums = base / "SHA256SUMS.txt"
        line = hashlib.sha256(asset.read_bytes()).hexdigest() + "  " + asset.name + "\n"
        sums.write_text(line)
        def verify():
            return command("verify_release.py", "--asset", asset, "--checksums", sums)
        assert verify().returncode == 0
        sums.write_text(line + line)
        duplicate = verify()
        assert duplicate.returncode != 0 and json.loads(duplicate.stdout)["error"] == "missing_or_duplicate_asset_checksum"
        sums.write_text(line.replace(asset.name, "other.zip"))
        assert verify().returncode != 0
        sums.write_text(line)
        asset.write_bytes(b"manipulated")
        mismatch = verify()
        assert mismatch.returncode != 0 and json.loads(mismatch.stdout)["error"] == "sha256_mismatch"
        config = base / "config.toml"
        config.write_text("# fake")
        admin = base / "admin.json"
        server = ThreadingHTTPServer(("127.0.0.1", 0), Server)
        runner = threading.Thread(target=server.serve_forever, daemon=True)
        runner.start()
        try:
            d = {"pid": 1234, "version": "1.0.0", "git_sha": "abcdef0", "token": TOKEN,
                 "config_path": str(config), "url": f"http://127.0.0.1:{server.server_port}"}
            def run(**changes):
                admin.write_text(json.dumps({**d, **changes}))
                result = command("probe.py", "--admin-file", admin, "--config", config)
                assert TOKEN not in result.stdout + result.stderr
                return result
            result = run()
            assert result.returncode == 0 and json.loads(result.stdout)["accounts_connected"] == 1
            assert "private" not in json.loads(result.stdout)
            seen = Server.seen
            remote = run(url="https://example.com:443")
            assert remote.returncode != 0 and json.loads(remote.stdout)["error"] == "discovery_not_literal_loopback"
            assert run(url=f"http://localhost:{server.server_port}").returncode != 0
            assert run(url=d["url"] + "/other").returncode != 0
            assert run(config_path=str(base / "wrong.toml")).returncode != 0
            assert Server.seen == seen
            Server.mode = "wrong_pid"
            wrong_pid = run()
            assert wrong_pid.returncode != 0 and json.loads(wrong_pid.stdout)["error"] == "pid_mismatch_or_unhealthy"
            Server.mode = "redirect"
            redirect = run()
            assert redirect.returncode != 0 and json.loads(redirect.stdout)["error"] == "admin_redirect_rejected"
        finally:
            server.shutdown()
            server.server_close()
            runner.join(timeout=5)
    print("Eleven local Agent/shared selectors, Hermes profile, no overwrite, SHA256 checks, and safe local probe passed")


if __name__ == "__main__":
    main()
