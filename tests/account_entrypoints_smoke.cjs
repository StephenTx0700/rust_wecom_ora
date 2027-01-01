// Real panel handlers, fake DOM and API. Never access the user's bridge or credentials.
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const root = path.join(__dirname, "..");
const html = fs.readFileSync(path.join(root, "orca-plugin/index.html"), "utf8");
new Function(html.match(/<script>([\s\S]*?)<\/script>/)[1]);
function panel(id) { return html.slice(html.indexOf('id="panel-' + id + '"'),html.indexOf('<!-- /panel-' + id + ' -->')); }
const overview=panel("overview"), accounts=panel("accounts"), groups=panel("groups");
assert.ok(overview.includes('id="manageAccountsBtn"'));
assert.ok(!overview.includes('id="pairBtn"') && !overview.includes('id="qrBox"'));
for(const id of ["pairBtn","pairMsg","qrBox","newAcctPairBtn","addAcctBtn","createBotBtn"]) {
  assert.ok(accounts.includes('id="'+id+'"'));
  assert.equal(html.match(new RegExp('id="'+id+'"',"g")).length,1);
}
assert.ok(accounts.includes('list="newAcctTargetSuggest"'));
assert.ok(!accounts.includes('id="newAcctBotId"') && !accounts.includes('id="newAcctSecret"'));
assert.match(accounts, /id="addAcctBtn"[^>]*disabled/);
assert.ok(groups.includes('id="groupAccountTarget"'));
assert.ok(!groups.includes('id="createBotBtn"'));
assert.match(html,/getElementById\("manageAccountsBtn"\)\.addEventListener\("click", openAccounts\)/);
const rust=fs.readFileSync(path.join(root,"src/admin.rs"),"utf8");
const api=rust.slice(rust.indexOf("async fn api_orchestration_create_bot("),rust.indexOf("struct PairStartPayload"));
assert.match(api,/\.request_bot_creation\(/);
assert.doesNotMatch(api,/write_soul|RuntimePrefsPatch|record_default_bot_id|default_terminal|write_config/);
const orca=fs.readFileSync(path.join(root,"src/orca.rs"),"utf8");
const req=orca.slice(orca.indexOf("pub async fn request_bot_creation("));
const body=req.slice(0,req.indexOf("\n    pub async fn ",10) > 0 ? req.indexOf("\n    pub async fn ",10) : req.indexOf("\n    fn ",10));
assert.match(body,/bot create --offer/);
assert.doesNotMatch(body,/write_soul|RuntimePrefsPatch|record_default_bot_id|default_terminal|write_config/);

const groupCode=html.slice(html.indexOf("    function currentMutationAccount()"),html.indexOf("    function openCreateBot()"));
const pairCode=html.slice(html.indexOf("    function endPairFlow()"),html.indexOf("    async function addAccount()"));
const addCode=html.slice(html.indexOf("    async function addAccount()"),html.indexOf("    function rerenderLocalizedDynamic()"));
function harness(configured=true) {
  const elements={};
  function el(id) { return elements[id] ||= {value:"",textContent:"",disabled:false,hidden:false,style:{},appendChild(){}}; }
  el("relayBotSelect").value="bot:relay";
  el("groupSelect").value="demo";
  el("newAcctId").value="fresh";
  let clicked=false, pending=null, seq=0, status="scanned";
  let deferred=null, apiCalls=[], refreshes=[];
  const document={
    getElementById:el,
    createElement:()=>({}),
    querySelector(selector){assert.equal(selector,'.tab-btn[data-tab="accounts"]');return {click(){clicked=true}};},
  };
  async function invoke(action,payload) {
    apiCalls.push({action,payload});
    if(action==="pairStart") return {ok:true,scode:"mock"};
    if(action==="pairStatus") {if(deferred) return deferred.promise;return {status,bot_id:"mock-new-robot"};}
    if(action==="pairApply") return {ok:true,message:"mock applied"};
    if(action==="setupOrchestration") return {ok:true,account_id:payload.account_id,soul_path:"mock",default_terminal:payload.relay_bot};
    if(action==="addAccount") return {ok:true,message:"mock added"};
    throw Error("Unexpected mutation "+action);
  }
  function schedule(fn,ms){assert.equal(ms,3000);pending=fn;return fn;}
  function clear(fn){if(pending===fn)pending=null;}
  const api=new Function("document","invoke","refreshAll","setTimeout","clearTimeout","t",
    `let pairSeq=0,pairState=null,pendingPairAccount="",pendingGroupKey="",groupSetupInFlight=false,pollTimer=null,stagedNewAcctBotId="",newAccountAdding=false;
     let selectedAccount="ops-test",selectedAccountDisabled=false,lastStatus={ok:true,selected_account:"ops-test",selected_account_enabled:true,ws_bot_id:${configured?'"existing"':'""'}};
     ${groupCode}\n${pairCode}\n${addCode}
     return {openAccounts,setupOrchestration,startPair,startNewAccountPair,cancelPair,addAccount,syncAccountMutationControls,
     switchAccount(id){selectedAccount=id;lastStatus={...lastStatus,selected_account:id};},
     invalidate(){lastStatus={ok:false};}, get staged(){return stagedNewAcctBotId;}};`)(
    document,invoke,async(...args)=>{refreshes.push(args)},schedule,clear,s=>s);
  return {...api,el,apiCalls,refreshes,get clicked(){return clicked},get staged(){return api.staged},
    setStatus(s){status=s;},
    delayPoll(){let resolve;deferred={promise:new Promise(r=>resolve=r),resolve};return deferred;},
    async tick(){assert.ok(pending);const fn=pending;pending=null;return fn()},
    hasPoll(){return !!pending},
  };
}
(async()=>{
  let h=harness();
  h.openAccounts();
  assert.ok(h.clicked);
  assert.equal(h.apiCalls.length,0,"Overview navigation must never dispatch");
  h.syncAccountMutationControls();
  assert.equal(h.el("pairAccountTarget").textContent,"ops-test");
  await h.startPair();
  assert.equal(h.apiCalls.length,0,"Configured account must confirm replacement");
  assert.ok(h.el("pairMsg").textContent.includes("ops-test"));
  await h.startPair();
  assert.deepEqual(h.apiCalls[0],{action:"pairStart",payload:{account_id:"ops-test"}});
  assert.equal(h.el("accountSelect").disabled,true);
  h.setStatus("scanned");
  await h.tick();
  assert.ok(h.hasPoll());
  h.cancelPair();
  assert.equal(h.el("accountSelect").disabled,false);
  assert.equal(h.hasPoll(),false);
  assert.ok(!h.apiCalls.some(c=>c.action==="pairApply"));

  h=harness();
  await h.startPair();await h.startPair();
  const wait=h.delayPoll();const inflight=h.tick();h.cancelPair();wait.resolve({status:"success"});await inflight;
  assert.ok(!h.apiCalls.some(c=>c.action==="pairApply"),"Canceled status response must never apply");
  h=harness(false);await h.startPair();h.setStatus("success");await h.tick();
  assert.deepEqual(h.apiCalls.map(c=>c.action),["pairStart","pairStatus","pairApply"]);
  assert.deepEqual(h.apiCalls[2].payload,{account_id:"ops-test"});
  assert.deepEqual(h.refreshes,[[false,"ops-test"]]);
  assert.equal(h.el("accountSelect").disabled,false);

  h=harness(false);await h.startPair();h.switchAccount("other");h.setStatus("success");await h.tick();
  assert.ok(!h.apiCalls.some(c=>c.action==="pairApply"),"Changed account cannot receive original binding");
  h=harness();h.invalidate();await h.startPair();assert.equal(h.apiCalls.length,0);

  h=harness();h.syncAccountMutationControls();assert.equal(h.el("addAcctBtn").disabled,true);await h.addAccount();
  assert.equal(h.apiCalls.length,0,"Blank credentials without completed scan must not consume server-side stale staging");
  await h.startNewAccountPair();h.setStatus("success");await h.tick();
  assert.deepEqual(h.apiCalls.map(c=>c.action),["pairStart","pairStatus"]);
  assert.deepEqual(h.apiCalls[0].payload,{pair_key:"__new__"});
  assert.equal(h.staged,"mock-new-robot");
  assert.equal(h.el("accountSelect").disabled,false);
  assert.equal(h.el("addAcctBtn").disabled,false);
  await h.addAccount();
  assert.deepEqual(h.apiCalls[2],{action:"addAccount",payload:{id:"fresh",bot_name:"",default_terminal:""}});
  assert.equal(h.staged,"");
  assert.equal(h.el("addAcctBtn").disabled,true);
  await h.addAccount();
  assert.equal(h.apiCalls.length,3,"A completed scan cannot be reused");
  h=harness();await h.startNewAccountPair();h.setStatus("success");await h.tick();
  await h.startNewAccountPair();assert.equal(h.el("addAcctBtn").disabled,true);
  h.cancelPair();await h.addAccount();assert.equal(h.staged,"");
  assert.ok(!h.apiCalls.some(c=>c.action==="addAccount"),"Canceled rescan cannot reuse previous staged credentials");

  h=harness();h.syncAccountMutationControls();
  assert.equal(h.el("groupAccountTarget").textContent,"ops-test");
  await h.setupOrchestration();
  assert.equal(h.apiCalls.length,0);
  assert.ok(h.el("setupMsg").textContent.includes("ops-test") && h.el("setupMsg").textContent.includes("bot:relay"));
  h.el("groupSelect").value="other-group";
  await h.setupOrchestration();assert.equal(h.apiCalls.length,0,"Changed group must reconfirm");
  await h.setupOrchestration();
  assert.deepEqual(h.apiCalls,[{action:"setupOrchestration",payload:{account_id:"ops-test",relay_bot:"bot:relay",group_name:"other-group"}}]);
  console.log("Credential entrypoints, navigation only, account-scoped rebind/cancel, new-account staging, group confirmation and backend creation isolation passed.");
})().catch(e=>{console.error(e);process.exitCode=1;});
