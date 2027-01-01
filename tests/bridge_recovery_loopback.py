"""Isolated Windows/Linux fault-injection integration test.

Run after cargo build: python tests/bridge_recovery_loopback.py [bridge_binary]
Uses a loopback-only WeCom stand-in, dummy credentials, temporary SQLite and
a nonexistent Orca CLI. Never uses live configuration or kills a live bridge.
The interrupted task fixtures model pre- and post-submission durable state;
this is NOT a real Orca execution/recovery test.
"""
import asyncio
from contextlib import closing
import json
import os
from pathlib import Path
import secrets
import socket
import sqlite3
import sys
import tempfile
import time

from aiohttp import ClientSession, web


async def main():
    default = "target/debug/wecom-orca-bridge" + (".exe" if os.name == "nt" else "")
    binary = Path(sys.argv[1] if len(sys.argv) > 1 else default).resolve()
    assert binary.is_file(), f"Build the bridge first: {binary}"
    connections, replies = asyncio.Queue(), asyncio.Queue()
    children = []

    async def ws_handler(request):
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        async for frame in ws:
            msg = frame.json()
            await ws.send_json(dict(headers=msg["headers"], errcode=0, errmsg="ok"))
            if msg["cmd"] == "aibot_subscribe":
                await connections.put(ws)
            elif msg["cmd"] in ("aibot_respond_msg", "aibot_send_msg"):
                await replies.put(msg)
        return ws

    async def send(ws, mid, rid, content="/tasks"):
        await ws.send_json(dict(cmd="aibot_msg_callback", headers=dict(req_id=rid),
            body=dict(msgid=mid, msgtype="text", chattype="single",
                create_time=int(time.time()), text=dict(content=content),
                **{"from": {"userid": "test"}})))

    app = web.Application()
    app.router.add_get("/", ws_handler)
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "127.0.0.1", 0).start()
    ws_port = runner.addresses[0][1]
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        admin = sock.getsockname()[1]
    token = secrets.token_hex(24)
    env = {k: v for k, v in os.environ.items() if k.upper() in
           ("SYSTEMROOT", "PATH", "TEMP", "TMP", "WINDIR")}
    try:
        with tempfile.TemporaryDirectory(prefix="wecom-recovery-test-") as directory:
            test_home = Path(directory) / "home"
            test_home.mkdir()
            env.update(HOME=str(test_home), USERPROFILE=str(test_home))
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
url = "ws://127.0.0.1:{ws_port}/"
streaming_reply = false
reconnect_min_backoff_secs = 1
reconnect_max_backoff_secs = 2
[wecom_callback]
[admin]
enabled = true
listen_addr = "127.0.0.1:{admin}"
token = "{token}"
""", encoding="utf8")
            dbfile = Path(directory) / "test.db"

            def read(query, params=()):
                with closing(sqlite3.connect(dbfile)) as db:
                    return db.execute(query, params).fetchall()

            async def start():
                child = await asyncio.create_subprocess_exec(str(binary),
                    "--config", str(cfg), cwd=directory, env=env,
                    stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL)
                children.append(child)
                return child, await asyncio.wait_for(connections.get(), 15)

            base = f"http://127.0.0.1:{admin}/api"
            headers = {"x-admin-token": token}
            try:
                first, ws = await start()
                await send(ws, "unique-before", "req-before")
                await asyncio.wait_for(replies.get(), 8)
                assert read("select count(*) from bridge_tasks where message='unique-before'") == [(1,)]
                account = read("select account from bridge_tasks where message='unique-before'")[0][0]

                # Simulated peer disconnect; actual bridge must re-subscribe and deduplicate.
                await ws.close()
                ws = await asyncio.wait_for(connections.get(), 15)
                await send(ws, "unique-before", "req-duplicate")
                await send(ws, "unique-after", "req-after")
                await asyncio.wait_for(replies.get(), 8)
                await asyncio.sleep(1)
                assert replies.empty(), "unexpected extra reply after duplicate"
                assert read("select count(*) from bridge_tasks where message='unique-before'") == [(1,)]
                assert read("select count(*) from bridge_tasks where message='unique-after'") == [(1,)]
                async with ClientSession() as client:
                    async with client.get(base + "/metrics", headers=headers) as response:
                        metrics = await response.json()
                    assert metrics["accounts_connected"] == 1 and metrics["total_reconnects"] >= 1
                print("PASS socket close/reconnect, cross-connection dedup, fresh request", flush=True)

                # Inject durable crash-boundary fixtures in the disposable DB only.
                scope = json.dumps({"direct": {"user_id": "test"}})
                ids = {}
                with closing(sqlite3.connect(dbfile)) as db:
                    with db:
                        for state in ("running", "queued", "waiting", "approval", "delivered", "delivery_failed"):
                            row = db.execute("insert into bridge_tasks(dedup,account,message,scope,status,updated) values(?,?,?,?,?,unixepoch())",
                                ("fixture-" + state, account, "fixture-" + state, scope, state))
                            ids[state] = row.lastrowid
                        db.execute("insert into task_runs(task,target,request_id,started,execution,delivery,attempts) values(?,?,?,unixepoch(),'running','pending',1)",
                            (ids["running"], "test-only", "fixture-original-request"))

                # Force-kill only the exact child launched above, not production.
                first.kill()
                await asyncio.wait_for(first.wait(), 8)
                second, ws = await start()
                got = dict(read("select message,status from bridge_tasks where message like 'fixture-%'"))
                assert got == {"fixture-running": "unknown", "fixture-queued": "recoverable",
                    "fixture-waiting": "recoverable", "fixture-approval": "recoverable",
                    "fixture-delivered": "delivered", "fixture-delivery_failed": "delivery_failed"}, got
                assert read("select request_id,execution,delivery,attempts from task_runs where task=?",
                    (ids["running"],)) == [("fixture-original-request", "unknown", "pending", 1)]

                await send(ws, "unique-after", "req-duplicate-restart")
                await send(ws, "unique-after-restart", "req-after-restart")
                await asyncio.wait_for(replies.get(), 8)
                await asyncio.sleep(2)
                assert replies.empty(), "unexpected automatic replay or duplicate"
                assert read("select count(*) from bridge_tasks where message='unique-after'") == [(1,)]
                assert read("select count(*) from bridge_tasks where message='unique-after-restart'") == [(1,)]
                print("PASS forced process kill, request identity retained, unknown/recoverable states, no automatic replay, restart dedup", flush=True)

                # Exercise the real worker entry point with the configured nonexistent CLI:
                # this isolates Orca unavailability without stopping the user's actual Orca.
                await send(ws, "missing-orca", "req-missing-orca", "test backend unavailable")
                failure = False
                deadline = time.monotonic() + 30
                while time.monotonic() < deadline:
                    try:
                        frame = await asyncio.wait_for(replies.get(), min(3, deadline-time.monotonic()))
                    except asyncio.TimeoutError:
                        continue
                    content = json.dumps(frame.get("body", {}), ensure_ascii=False)
                    if "执行失败" in content or "Orca" in content and ("失败" in content or "不可用" in content):
                        failure = True
                        break
                assert failure, "Orca unavailability did not produce a user-visible error"
                for _ in range(40):
                    state = read("select status from bridge_tasks where message='missing-orca'")
                    if state and state[0][0] in ("rejected", "unknown", "delivery_failed"):
                        break
                    await asyncio.sleep(.25)
                assert state and state[0][0] in ("rejected", "unknown", "delivery_failed"), state
                await send(ws, "missing-orca", "req-missing-orca-replay", "test backend unavailable")
                await send(ws, "after-unavailable", "req-after-unavailable")
                await asyncio.wait_for(replies.get(), 8)
                await asyncio.sleep(1)
                assert replies.empty(), "duplicate failed request or unexpected reply"
                assert read("select count(*) from bridge_tasks where message='missing-orca'") == [(1,)]
                print("PASS missing Orca CLI: user-visible failure, terminal task, dedup, bridge remains responsive", flush=True)

                async with ClientSession() as client:
                    async with client.post(base + "/shutdown", headers=headers) as response:
                        assert response.status == 200
                await asyncio.wait_for(second.wait(), 20)
                assert second.returncode == 0
                print("PASS graceful stop of isolated instance", flush=True)
            finally:
                for child in children:
                    if child.returncode is None:
                        child.kill()
                        await child.wait()
    finally:
        await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())
