const assert = require("node:assert/strict");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const {pathToFileURL}=require("node:url");
(async () => {
  const home=fs.mkdtempSync(path.join(os.tmpdir(),"bridge-sidecar-mock-"));
  const old={...process.env}, oldFetch=global.fetch, oldKill=process.kill, oldTimeout=global.setTimeout;
  process.env.USERPROFILE=home;
  process.env.HOME=home;
  delete process.env.WECOM_BRIDGE_ADMIN_URL;
  delete process.env.WECOM_BRIDGE_ADMIN_TOKEN;
  const bridge=path.join(home,".wecom-orca-bridge");
  fs.mkdirSync(bridge);
  const pid=123456;
  fs.writeFileSync(path.join(bridge,"sidecar.pid"),String(pid));
  const admin=path.join(bridge,"admin.json");
  fs.writeFileSync(admin,JSON.stringify({url:"http://127.0.0.1:49999",token:"fixture",pid,git_sha:"mock"}));
  process.env.WECOM_BRIDGE_ADMIN_FILE=admin;
  let online=false, alive=true, returnedPid=pid, posts=0, aliveChecks=0, exitAfter=Infinity;
  process.kill=(p,sig)=>{
    assert.equal(sig,0,"No actual stop signal may be sent by Sidecar");
    assert.equal(p,pid);
    aliveChecks++;
    if(aliveChecks>=exitAfter) alive=false;
    if(!alive) {const error=Error("gone");error.code="ESRCH";throw error;}
  };
  global.fetch=async (url,options)=>{
    assert.equal(options.headers["X-Admin-Token"],"fixture");
    assert.ok(url.startsWith("http://127.0.0.1:49999/"));
    if(!online) throw Error("offline");
    if(url.endsWith("/api/status")) return {ok:true,json:async()=>({ok:true})};
    if(url.endsWith("/api/metrics")) return {ok:true,json:async()=>({ok:true,pid:returnedPid,in_flight_turns:0})};
    if(url.endsWith("/api/shutdown")) {posts++;online=false;return {ok:true,json:async()=>({ok:true})};}
    throw Error("unexpected path");
  };
  global.setTimeout=(fn)=>setImmediate(fn); // no real 90s sleep
  try {
    const {handleAction}=await import(pathToFileURL(path.join(__dirname,"../orca-plugin/worker.js")).href);
    assert.equal((await handleAction("sidecarStop")).ok,false,"Offline live PID is not proof of safe shutdown");
    assert.equal(posts,0);
    online=true;returnedPid=pid+1;
    assert.equal((await handleAction("sidecarStop")).ok,false,"Mismatched API PID must reject stop");
    assert.equal(posts,0);
    online=true;returnedPid=pid;alive=true;exitAfter=Infinity;
    let result=await handleAction("sidecarStop");
    assert.equal(result.ok,false,"Disconnected API while PID lives is not a completed stop");
    assert.equal(result.timeout,true);
    assert.equal(posts,1);
    online=true;alive=true;aliveChecks=0;exitAfter=4;
    result=await handleAction("sidecarStop");
    assert.equal(result.ok,true,"Authenticated exact PID followed until exit");
    assert.equal(posts,2);
    assert.equal(fs.existsSync(path.join(bridge,"sidecar.pid")),false);
    console.log("PASS: stale PID fail closed, mismatched API PID rejected, API loss not exit, confirmed original process exit.");
  } finally {
    global.fetch=oldFetch;global.setTimeout=oldTimeout;process.kill=oldKill;
    for(const key of Object.keys(process.env)) if(!(key in old)) delete process.env[key];
    for(const [key,val] of Object.entries(old)) process.env[key]=val;
    fs.rmSync(home,{recursive:true,force:true});
  }
})().catch(e=>{console.error(e);process.exitCode=1;});
