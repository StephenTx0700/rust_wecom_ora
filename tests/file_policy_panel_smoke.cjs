const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const html = fs.readFileSync(path.join(__dirname,"../orca-plugin/index.html"),"utf8");
new Function(html.split("<script>")[1].split("</script>")[0]);
const nodes = {};
function node() { return {value:"",textContent:"",children:[],disabled:false,append(x){this.children.push(x);},replaceChildren(){this.children=[];},}; }
const document = {getElementById:id=>nodes[id]??=node(),createElement:()=>node()};
const base = {local_roots:[],remote_roots:[],account_dirs:{},host_dirs:{},max_file_upload_bytes:1024};
const saved = JSON.parse(JSON.stringify(base));
const edits=[];
async function invoke(action,payload){
  if(action==="filePolicy") return {ok:true,running:base,saved,accounts:["ops","other"],restart_required:JSON.stringify(base)!==JSON.stringify(saved)};
  assert.equal(action,"saveFilePolicy");
  edits.push(JSON.parse(JSON.stringify(payload)));
  if(payload.scope==="global"){saved.local_roots=payload.local_roots;saved.remote_roots=payload.remote_roots;}
  if(payload.scope==="account"){
    if(payload.inherit)delete saved.account_dirs[payload.account];
    else saved.account_dirs[payload.account]=payload.roots;
  }
  if(payload.scope==="host"){
    if(payload.inherit)delete saved.host_dirs[payload.host];
    else saved.host_dirs[payload.host]=payload.roots;
  }
  return {ok:true};
}
const js=html.slice(html.indexOf("const fp = id =>"),html.indexOf("async function saveSettings()"));
const load=new Function("document","invoke","isEnglish","selectedAccount",js+";return loadFilePolicy;")(document,invoke,true,"ops");
(async()=>{
  await load(true);
  assert.match(nodes.fpStatus.textContent,/match/);
  assert.match(nodes.fpRunning.textContent,/Conversation-only/);
  assert.match(nodes.fpRunning.textContent,/Remote files disabled/);
  assert.equal(nodes.fpAccount.value,"ops");
  assert.equal(nodes.fpAccountMode.value,"inherit");
  nodes.fpLocal.value="D:/reports\nD:/exports\n";
  nodes.fpLocal.oninput();
  nodes.fpRemote.value="/srv/reports";
  nodes.fpRemote.oninput();
  await nodes.fpSaveGlobal.onclick();
  assert.deepEqual(edits[0],{scope:"global",local_roots:["D:/reports","D:/exports"],remote_roots:["/srv/reports"]});
  assert.match(nodes.fpStatus.textContent,/Restart Bridge safely/);
  assert.match(nodes.fpRunning.textContent,/Conversation-only/);
  nodes.fpAccountMode.value="override";
  nodes.fpAccountMode.onchange();
  nodes.fpAccountRoots.value="";
  nodes.fpAccountRoots.oninput();
  nodes.fpAccount.value="other";
  nodes.fpAccount.onchange();
  assert.equal(nodes.fpAccount.value,"ops","do not silently discard unsaved scope");
  await nodes.fpSaveAccount.onclick();
  assert.deepEqual(edits[1],{scope:"account",account:"ops",inherit:false,roots:[]});
  assert.equal(nodes.fpAccountMode.value,"override");
  nodes.fpAccountMode.value="inherit";nodes.fpAccountMode.onchange();
  await nodes.fpSaveAccount.onclick();
  assert.deepEqual(edits[2],{scope:"account",account:"ops",inherit:true,roots:[]});
  nodes.fpHost.value="work-host";nodes.fpHost.onchange();
  nodes.fpHostMode.value="override";nodes.fpHostMode.onchange();
  nodes.fpHostRoots.value="/srv/subdir";nodes.fpHostRoots.oninput();
  await nodes.fpSaveHost.onclick();
  assert.deepEqual(edits[3],{scope:"host",host:"work-host",inherit:false,roots:["/srv/subdir"]});
  console.log("File policy panel scopes, empty override, pending restart and unsaved edit guards passed");
})().catch(e=>{console.error(e);process.exitCode=1;});
