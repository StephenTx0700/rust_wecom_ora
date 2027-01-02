
const assert=require("node:assert/strict"), fs=require("node:fs"), path=require("node:path");
const html=fs.readFileSync(path.join(__dirname,"../orca-plugin/index.html"),"utf8");
new Function(html.split("<script>")[1].split("</script>")[0]);
assert.equal((html.match(/id="filePolicyCard"/g)||[]).length,1);
const section=html.slice(html.indexOf('id="panel-directories"'),html.indexOf('<!-- /panel-directories -->'));
for(const id of ["contextDirInput","outputDirInput","filePolicyCard","dirBrowse","dirInspect","dirStageAllow"]) assert.ok(section.includes('id="'+id+'"'),id);
const nodes={};
function node(){return {value:"",textContent:"",children:[],disabled:false,append(x){this.children.push(x)},replaceChildren(){this.children=[]},classList:{contains(){return false}},closest(){return {open:false}}};}
const document={getElementById:id=>nodes[id]??=node(),createElement:()=>node(),querySelector:()=>node()};
let response=null, delay=null, calls=[];
const base={local_roots:["D:/reports"],remote_roots:["/srv/existing"],account_dirs:{},host_dirs:{},max_file_upload_bytes:1048576};
const saved=JSON.parse(JSON.stringify(base));
async function invoke(action,payload){
  calls.push({action,payload:JSON.parse(JSON.stringify(payload||{}))});
  if(action==="filePolicy")return {ok:true,running:base,saved,accounts:["ops","other"],restart_required:false};
  assert.equal(action,"directories");
  if(delay)return delay;
  return response;
}
const fileJs=html.slice(html.indexOf("const fp = id =>"),html.indexOf("async function saveSettings()"));
const dirJs=html.slice(html.indexOf("// Directory discovery and preview"),html.indexOf("function currentMutationAccount()"));
const start='let selectedAccount="",selectedAccountDisabled=false,lastStatus=null,currentMode="direct",formDirty=false;\n';
const finishJs='function select(account,target,mode){selectedAccount=account;lastStatus={ok:true,selected_account:account,selected_account_enabled:true,default_terminal:target};currentMode=mode;document.getElementById("targetSelect").value=target;directorySyncRoute();}\nreturn {select,directoryOperation,directoryStageOutput,directoryStageContext,directoryStageAllow,loadFilePolicy,getState:()=>directoryState,getDirty:()=>formDirty};';
const main=new Function("document","invoke","isEnglish",start+fileJs+"\n"+dirJs+finishJs)(document,invoke,true);
function res(acct,target,location,host,recommendation,check=null,authorization=null){
  return {ok:true,account_id:acct,route:{target,location,host,working_dir:"/work"},context_dir:"",local_output_dir:"",direct_scoped_output:location==="local",running_local_roots:base.local_roots,running_remote_roots:base.remote_roots,max_file_bytes:1048576,recommendation,recommendation_create:!!recommendation,check,authorization};
}
function checked(path){return {path,canonical_path:path,safe:true,exists:true,readable:true,writable:true,write_check:"temporary_marker",detail:"checked",children:[path+"/subdir"]};}
(async()=>{
  main.select("ops","bot:local","direct");
  response=res("ops","bot:local","local",null,"D:/outputs");
  await main.directoryOperation("discover");
  assert.equal(nodes.dirPath.value,"D:/outputs");
  response=res("ops","bot:local","local",null,null,checked("D:/outputs"),"not_authorized");
  await main.directoryOperation("inspect");
  assert.equal(calls.at(-1).payload.expected_target,"bot:local");
  assert.equal(nodes.dirStageOutput.disabled,false);
  assert.equal(nodes.dirChildren.children.length,1);
  main.directoryStageOutput();
  assert.equal(nodes.outputDirInput.value,"D:/outputs");
  assert.equal(main.getDirty(),true);
  assert.ok(calls.every(x=>x.action!=="saveSettings"));
  main.select("ops","bot:remote@dev","mail");
  response=res("ops","bot:remote@dev","remote","dev","/home/dev/wecom-outputs");
  await main.directoryOperation("discover");
  response=res("ops","bot:remote@dev","remote","dev",null,checked("/home/dev/wecom-outputs"),"not_authorized");
  await main.directoryOperation("browse");
  assert.equal(calls.at(-1).payload.expected_host,"dev");
  assert.equal(nodes.dirStageOutput.disabled,true);
  assert.equal(nodes.dirStageContext.disabled,true);
  await main.directoryStageAllow();
  assert.equal(nodes.fpHost.value,"dev");
  assert.equal(nodes.fpHostMode.value,"override");
  assert.equal(nodes.fpHostRoots.value,"/srv/existing\n/home/dev/wecom-outputs");
  assert.ok(calls.every(x=>x.action!=="saveFilePolicy"),"recommendation only staged");
  main.select("ops","bot:paired","mail");
  response=res("ops","bot:paired","remote_unavailable","Ubuntu (WSL)",null);
  await main.directoryOperation("discover");
  assert.equal(nodes.dirPath.disabled,true);
  assert.equal(nodes.dirBrowse.disabled,true);
  // A late response cannot populate options or paths for another account.
  let finish;
  delay=new Promise(resolve=>{finish=resolve});
  main.select("ops","bot:old","mail");
  const pending=main.directoryOperation("discover");
  main.select("other","bot:new","mail");
  finish(res("ops","bot:old","remote","old","/private/old"));
  await pending;delay=null;
  assert.notEqual(nodes.dirPath.value,"/private/old");
  assert.equal(main.getState(),null);
  console.log("Directory center: scope, local/remote, explicit staging, inherited roots, unavailable host and stale-result guards passed");
})().catch(e=>{console.error(e);process.exitCode=1;});
