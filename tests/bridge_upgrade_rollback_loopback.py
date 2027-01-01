"""Exercise old -> candidate -> old using disposable config and SQLite.

Usage: python tests/bridge_upgrade_rollback_loopback.py OLD_BINARY NEW_BINARY
Uses a loopback WeCom stub and nonexistent Orca CLI; never touches the live DB,
installs a plugin, overwrites an executable or stops a pre-existing process.
"""
import asyncio
from contextlib import closing
import hashlib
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
    if len(sys.argv) != 3:
        raise SystemExit("provide old and candidate executable paths")
    old, new = (Path(p).resolve() for p in sys.argv[1:])
    assert old.is_file() and new.is_file() and old != new
    digest = lambda p: hashlib.file_digest(p.open("rb"), "sha256").hexdigest()
    a, b = digest(old), digest(new)
    assert a != b, "candidate must be different from old binary"
    print("old_sha256", a, "candidate_sha256", b, flush=True)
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

    async def send(ws, mid, rid):
        await ws.send_json(dict(cmd="aibot_msg_callback", headers=dict(req_id=rid),
            body=dict(msgid=mid, msgtype="text", chattype="single",
                create_time=int(time.time()), text=dict(content="/tasks"),
                **{"from": {"userid": "upgrade-test"}})))

    app = web.Application()
    app.router.add_get("/", ws_handler)
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "127.0.0.1", 0).start()
    ws_port = runner.addresses[0][1]
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        admin = s.getsockname()[1]
    token = secrets.token_hex(24)
    env = {k: v for k, v in os.environ.items() if k.upper() in
           ("SYSTEMROOT", "PATH", "TEMP", "TMP", "WINDIR")}
    try:
        with tempfile.TemporaryDirectory(prefix="wecom-upgrade-test-") as directory:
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
[wecom_callback]
[admin]
enabled = true
listen_addr = "127.0.0.1:{admin}"
token = "{token}"
""", encoding="utf8")
            cfg_original = cfg.read_bytes()
            dbfile = Path(directory) / "test.db"
            base = f"http://127.0.0.1:{admin}/api"
            headers = {"x-admin-token": token}

            def read(query, params=()):
                with closing(sqlite3.connect(dbfile)) as db:
                    return db.execute(query, params).fetchall()

            async def start(binary):
                child = await asyncio.create_subprocess_exec(str(binary), "--config", str(cfg),
                    cwd=directory, env=env, stdout=asyncio.subprocess.DEVNULL,
                    stderr=asyncio.subprocess.DEVNULL)
                children.append(child)
                ws = await asyncio.wait_for(connections.get(), 20)
                return child, ws

            async def stop(child):
                async with ClientSession() as client:
                    async with client.post(base + "/shutdown", headers=headers) as response:
                        assert response.status == 200, response.status
                await asyncio.wait_for(child.wait(), 25)
                assert child.returncode == 0
                assert cfg.read_bytes() == cfg_original, "config mutated"
                assert read("pragma integrity_check") == [("ok",)]

            async def command_once(ws, fresh, duplicate=None):
                if duplicate:
                    await send(ws, duplicate, "dup-"+fresh)
                await send(ws, fresh, "req-"+fresh)
                await asyncio.wait_for(replies.get(), 10)
                await asyncio.sleep(1)
                assert replies.empty(), "unexpected second response"
                for item in [fresh] + ([duplicate] if duplicate else []):
                    assert read("select count(*) from bridge_tasks where message=?", (item,)) == [(1,)]

            try:
                p, ws = await start(old)
                await command_once(ws, "before-upgrade")
                account, scope = read("select account,scope from bridge_tasks where message='before-upgrade'")[0]
                with closing(sqlite3.connect(dbfile)) as db:
                    with db:
                        for state in ("delivered", "delivery_failed", "recoverable"):
                            db.execute("insert into bridge_tasks(dedup,account,message,scope,status,updated) values(?,?,?,?,?,unixepoch())",
                                ("fixture-"+state, account, "fixture-"+state, scope, state))
                expected = dict(read("select message,status from bridge_tasks where message like 'fixture-%'"))
                await stop(p)
                print("PASS original release stopped safely; baseline config/database intact", flush=True)

                p, ws = await start(new)
                await command_once(ws, "after-upgrade", "before-upgrade")
                assert dict(read("select message,status from bridge_tasks where message like 'fixture-%'")) == expected
                await stop(p)
                print("PASS candidate opens existing database; prior task states and dedup preserved", flush=True)

                p, ws = await start(old)
                await command_once(ws, "after-rollback", "after-upgrade")
                assert dict(read("select message,status from bridge_tasks where message like 'fixture-%'")) == expected
                assert read("select count(*) from bridge_tasks where message in ('before-upgrade','after-upgrade','after-rollback')") == [(3,)]
                await stop(p)
                print("PASS rollback to old release; config unchanged, SQLite integrity and cross-version dedup preserved", flush=True)
            finally:
                for child in children:
                    if child.returncode is None:
                        child.kill()
                        await child.wait()
    finally:
        await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())
