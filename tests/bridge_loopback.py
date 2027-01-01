"""Run after cargo build. Uses aiohttp, a temporary DB, and a loopback-only WeCom stand-in."""
import argparse
import asyncio
import hashlib
import os
from pathlib import Path
import secrets
import socket
import sqlite3
import tempfile
import time

from aiohttp import web, ClientSession


async def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", nargs="?", default="target/debug/wecom-orca-bridge" + (".exe" if os.name == "nt" else ""))
    parser.add_argument("--expected-git-sha")
    parser.add_argument("--expected-sha256")
    args = parser.parse_args()
    binary = Path(args.binary).resolve()
    if args.expected_sha256:
        actual = hashlib.sha256(binary.read_bytes()).hexdigest()
        assert actual == args.expected_sha256.lower(), "binary digest mismatch"
    replies = asyncio.Queue()

    async def ws_handler(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        async for frame in ws:
            msg = frame.json()
            await ws.send_json(dict(headers=msg["headers"], errcode=0, errmsg="ok"))
            if msg["cmd"] == "aibot_subscribe":
                for n in range(2):
                    await ws.send_json(dict(cmd="aibot_msg_callback", headers=dict(req_id=f"req-{n}"),
                        body=dict(msgid="duplicate", msgtype="text", chattype="single",
                                  create_time=int(time.time()), text=dict(content="/tasks"),
                                  **{"from": {"userid": "test"}})))
            elif msg["cmd"] in ("aibot_send_msg", "aibot_respond_msg"):
                await replies.put(msg)
        return ws

    app = web.Application()
    app.router.add_get("/", ws_handler)
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "127.0.0.1", 0).start()
    port = runner.addresses[0][1]
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        admin = sock.getsockname()[1]
    token = secrets.token_hex(24)
    try:
        with tempfile.TemporaryDirectory() as directory:
            cfg = Path(directory) / "config.toml"
            cfg.write_text(f"""
mode = "ws_bot"
[sqlite]
path = "./test.db"
[session]
[media]
storage_dir = "./attachments"
[orca]
backend = "cli_orchestration"
cli_bin = "./no-agent"
followups_enabled = false
[wecom_ws]
enabled = true
bot_id = "test"
secret = "test"
url = "ws://127.0.0.1:{port}/"
streaming_reply = false
[wecom_callback]
[admin]
enabled = true
listen_addr = "127.0.0.1:{admin}"
token = "{token}"
""", encoding="utf8")
            env = {k:v for k,v in os.environ.items() if k.upper() in
                   ("SYSTEMROOT","PATH","TEMP","TMP","WINDIR")}
            # Isolate secondary home discovery from the actual running Bridge.
            test_home = Path(directory) / "home"
            test_home.mkdir()
            env.update(HOME=str(test_home), USERPROFILE=str(test_home))
            proc = await asyncio.create_subprocess_exec(str(binary), "--config", str(cfg),
                cwd=directory, env=env, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT)
            try:
                reply = await asyncio.wait_for(replies.get(), 10)
                assert reply["body"]
                base = f"http://127.0.0.1:{admin}/api"
                headers = {"x-admin-token":token}
                async with ClientSession() as client:
                    metrics = await (await client.get(base+"/metrics", headers=headers)).json()
                    assert metrics["pid"] == proc.pid and metrics["ok"]
                    if args.expected_git_sha:
                        assert metrics["git_sha"] == args.expected_git_sha
                        print("Verified isolated executable PID and build Git SHA", proc.pid, metrics["git_sha"])
                    assert (await client.get(base+"/tasks")).status == 401
                    assert (await client.get(base+"/file-policy")).status == 401
                    original = cfg.read_bytes()
                    # New accounts require a completed QR flow; old clients may
                    # send empty credential fields, never manually supplied secrets.
                    for payload in (dict(id="fresh"), dict(id="fresh",bot_id="fake",secret="fake"),
                                    dict(id="fresh",bot_id="fake"), dict(id="fresh",secret="fake")):
                        assert (await client.post(base+"/accounts",headers=headers,json=payload)).status == 400
                    assert (await client.post(base+"/accounts",json=dict(id="fresh"))).status == 401
                    assert cfg.read_bytes() == original
                    global_policy = dict(scope="global", local_roots=[str(Path(directory)/"trusted")], remote_roots=["/srv/reports"])
                    assert (await client.post(base+"/file-policy",json=global_policy)).status == 401
                    assert cfg.read_bytes() == original
                    current = await (await client.get(base+"/file-policy",headers=headers)).json()
                    assert current["ok"] and current["running"] == current["saved"] and not current["restart_required"]
                    assert current["running"]["local_roots"] == []
                    bad = dict(scope="global",local_roots=["relative-file"],remote_roots=[])
                    assert (await client.post(base+"/file-policy",headers=headers,json=bad)).status == 400
                    assert cfg.read_bytes() == original
                    assert (await client.post(base+"/file-policy",headers=headers,json=global_policy)).status == 200
                    pending = await (await client.get(base+"/file-policy",headers=headers)).json()
                    assert pending["restart_required"] and pending["running"]["local_roots"] == []
                    assert pending["saved"]["local_roots"] == global_policy["local_roots"]
                    account = current["accounts"][0]
                    override = dict(scope="account", account=account, inherit=False, roots=[])
                    assert (await client.post(base+"/file-policy",headers=headers,json=override)).status == 200
                    host = dict(scope="host",host="work-host",inherit=False,roots=[])
                    assert (await client.post(base+"/file-policy",headers=headers,json=host)).status == 200
                    pending = await (await client.get(base+"/file-policy",headers=headers)).json()
                    assert pending["saved"]["account_dirs"][account] == []
                    assert pending["saved"]["host_dirs"]["work-host"] == []
                    host["inherit"] = True
                    assert (await client.post(base+"/file-policy",headers=headers,json=host)).status == 200
                    pending = await (await client.get(base+"/file-policy",headers=headers)).json()
                    assert "work-host" not in pending["saved"]["host_dirs"]
                    assert pending["running"] == current["running"]
                    page = await (await client.get(base+"/tasks",headers=headers)).json()
                    assert page["ok"] and not page["tasks"]
                    db = sqlite3.connect(Path(directory)/"test.db")
                    try:
                        db.execute("""INSERT INTO bridge_tasks(dedup,account,message,scope,status,updated)
                            VALUES('fixture',?,'fixture','{}','waiting',unixepoch())""",(page["account"],))
                        db.commit()
                        assert db.execute("SELECT COUNT(*) FROM bridge_tasks WHERE message='duplicate'").fetchone()[0] == 1
                    finally:
                        db.close()
                    page = await (await client.get(base+"/tasks?status=waiting",headers=headers)).json()
                    body = dict(account=page["account"], id=page["tasks"][0]["id"])
                    for expected in (200,409):
                        result = await client.post(base+"/tasks/cancel-waiting",headers=headers,json=body)
                        assert result.status == expected, result.status
                    await client.post(base+"/shutdown", headers=headers)
                await asyncio.wait_for(proc.wait(), 15)
                assert proc.returncode == 0 and replies.empty()
                # The saved policy must take effect only in a newly started test process.
                next_proc = await asyncio.create_subprocess_exec(str(binary), "--config", str(cfg),
                    cwd=directory, env=env, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.STDOUT)
                try:
                    async with ClientSession() as client:
                        active = None
                        for _ in range(80):
                            try:
                                async with client.get(base+"/file-policy",headers=headers) as resp:
                                    if resp.status == 200:
                                        active = await resp.json()
                                        break
                            except OSError:
                                pass
                            await asyncio.sleep(.1)
                        assert active and active["ok"] and not active["restart_required"]
                        assert active["running"]["local_roots"] == global_policy["local_roots"]
                        assert active["running"]["account_dirs"][account] == []
                        assert active["running"]["remote_roots"] == ["/srv/reports"]
                        assert "work-host" not in active["running"]["host_dirs"]
                        await client.post(base+"/shutdown",headers=headers)
                    await asyncio.wait_for(next_proc.wait(),15)
                    assert next_proc.returncode==0
                finally:
                    if next_proc.returncode is None:
                        next_proc.kill()
                    output,_=await next_proc.communicate()
                    if next_proc.returncode:
                        print(output.decode(errors="replace").replace(token,"***")[-1000:])
                print("Loopback WS deduplication, task API, file policy authorization/persistence/restart, cancellation and shutdown passed")
            finally:
                if proc.returncode is None:
                    proc.kill()
                output, _ = await proc.communicate()
                if proc.returncode:
                    print(output.decode(errors="replace").replace(token, "***")[-1000:])
    finally:
        await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())
