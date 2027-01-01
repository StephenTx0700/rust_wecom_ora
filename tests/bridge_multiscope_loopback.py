"""Two mock WeCom accounts + distinct single/group scopes; no external calls."""
import asyncio
from contextlib import closing
import json
import os
from pathlib import Path
import re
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
    assert binary.is_file()
    subscribed, replies = asyncio.Queue(), asyncio.Queue()

    async def ws_handler(request):
        account = request.match_info["account"]
        ws = web.WebSocketResponse()
        await ws.prepare(request)
        async for frame in ws:
            msg = frame.json()
            await ws.send_json(dict(headers=msg["headers"], errcode=0, errmsg="ok"))
            if msg["cmd"] == "aibot_subscribe":
                await subscribed.put((account, ws))
            elif msg["cmd"] in ("aibot_respond_msg", "aibot_send_msg"):
                await replies.put((account, msg))
        return ws

    async def send(ws, mid, rid, user, group=None):
        body = dict(msgid=mid, msgtype="text", chattype="group" if group else "single",
            create_time=int(time.time()), text=dict(content="/tasks"),
            **{"from": {"userid": user}})
        if group:
            body["chatid"] = group
        await ws.send_json(dict(cmd="aibot_msg_callback", headers=dict(req_id=rid), body=body))

    app = web.Application()
    app.router.add_get("/{account}", ws_handler)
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
        with tempfile.TemporaryDirectory(prefix="wecom-multiscope-") as directory:
            test_home = Path(directory) / "home"
            test_home.mkdir()
            env.update(HOME=str(test_home), USERPROFILE=str(test_home))
            cfg = Path(directory) / "config.toml"
            cfg.write_text(f"""
mode = "ws_bot"
group_trigger = "always"
allowed_users = ["alice", "bob"]
allowed_chats = ["test-room"]
deny_users = ["mallory"]
[sqlite]
path = "./test.db"
[session]
group_isolation = "per_user"
[media]
storage_dir = "./attachments"
[orca]
backend = "cli_orchestration"
cli_bin = "./no-agent"
followups_enabled = false
[wecom_ws]
[wecom_callback]
[admin]
enabled = true
listen_addr = "127.0.0.1:{admin}"
token = "{token}"
[[wecom_accounts]]
id="a"
enabled=true
[wecom_accounts.ws]
enabled=true
bot_id="bot-a"
secret="test-a"
streaming_reply=false
url="ws://127.0.0.1:{ws_port}/a"
[[wecom_accounts]]
id="b"
enabled=true
[wecom_accounts.ws]
enabled=true
bot_id="bot-b"
secret="test-b"
streaming_reply=false
url="ws://127.0.0.1:{ws_port}/b"
""", encoding="utf8")
            dbfile = Path(directory) / "test.db"
            child = await asyncio.create_subprocess_exec(str(binary), "--config", str(cfg),
                cwd=directory, env=env, stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL)
            try:
                sockets = dict([await asyncio.wait_for(subscribed.get(), 15),
                                await asyncio.wait_for(subscribed.get(), 15)])
                assert set(sockets)=={"a","b"}, sockets.keys()
                scopes = {
                    "a-alice": ("a","alice",None),
                    "a-bob": ("a","bob",None),
                    "b-alice": ("b","alice",None),
                    "a-group-alice": ("a","alice","test-room"),
                    "a-group-bob": ("a","bob","test-room"),
                }
                ids = {}
                with closing(sqlite3.connect(dbfile)) as db:
                    with db:
                        for name,(account,user,group) in scopes.items():
                            scope = {"group":{"chat_id":group,"user_id":user}} if group else {"direct":{"user_id":user}}
                            ids[name] = db.execute("insert into bridge_tasks(dedup,account,message,scope,status,updated) values(?,?,?,?,?,unixepoch())",
                                (name,account,"fixture-"+name,json.dumps(scope, separators=(",",":")),"delivered")).lastrowid
                await asyncio.gather(*(send(sockets[account], "shared-id" if name in ("a-alice","b-alice") else name,
                    name,user,group) for name,(account,user,group) in scopes.items()))
                received = {}
                for _ in scopes:
                    account,frame=await asyncio.wait_for(replies.get(), 12)
                    rid=frame["headers"]["req_id"]
                    assert rid in scopes and rid not in received, (account,rid)
                    assert account==scopes[rid][0]
                    content=frame["body"].get("markdown",{}).get("content","")
                    if not content:
                        content=frame["body"].get("stream",{}).get("content","")
                    shown={int(x) for x in re.findall(r"#(\d+)",content)}
                    assert shown=={ids[rid]}, (rid,shown,ids[rid])
                    received[rid]=True
                print("PASS five concurrent private/group scopes, two accounts, task-list ownership and cross-account same-message-ID isolation", flush=True)
                await send(sockets["a"],"shared-id","duplicate-a","alice")
                await send(sockets["b"],"shared-id","duplicate-b","alice")
                await asyncio.sleep(1)
                assert replies.empty(), "duplicate same-account message leaked a reply"
                await send(sockets["a"],"denied-user","denied-user","mallory")
                await send(sockets["a"],"denied-group","denied-group","alice","not-allowed")
                await asyncio.sleep(2)
                while not replies.empty():
                    account,frame=replies.get_nowait()
                    content=json.dumps(frame["body"], ensure_ascii=False)
                    assert not re.search(r"#\d+",content), "denied scope received task list"
                with closing(sqlite3.connect(dbfile)) as db:
                    assert db.execute("select account,count(*) from bridge_tasks where message='shared-id' group by account order by account").fetchall()==[("a",1),("b",1)]
                    assert db.execute("select count(*) from task_runs").fetchone()==(0,)
                    assert db.execute("pragma integrity_check").fetchone()==("ok",)
                print("PASS cross-account dedup, per-user deny/group whitelist and no Orca dispatch for control commands", flush=True)
                async with ClientSession() as client:
                    base=f"http://127.0.0.1:{admin}/api"
                    async with client.get(base+"/metrics",headers={"X-Admin-Token":token}) as response:
                        metrics=await response.json()
                    assert metrics["accounts_connected"]==2
                    async with client.post(base+"/shutdown",headers={"X-Admin-Token":token}) as response:
                        assert response.status==200
                await asyncio.wait_for(child.wait(),20)
                assert child.returncode==0
            finally:
                if child.returncode is None:
                    child.kill()
                    await child.wait()
    finally:
        await runner.cleanup()


if __name__ == "__main__":
    asyncio.run(main())
