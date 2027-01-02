/**
 * Orca store screenshots from our CURRENT index.html, using synthetic data only.
 * Run: node scripts/shot/make-assets.mjs [--only=cover|overview|routing|group|stats|sessions|agent|icon]
 * No real admin.json, credential, bridge service, account, or message is read.
 */
import http from "node:http";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../..");
const PLUGIN = path.join(ROOT, "orca-plugin");
const ASSETS = path.join(PLUGIN, "assets");
const DEMO_VERSION = JSON.parse(fs.readFileSync(path.join(PLUGIN, "orca-plugin.json"), "utf8")).version;
const W = 1600, H = 1000;
const DEMO_TIME = 1798807200;
const ACCOUNT = "demo-dev";
const BOT = "bot:demo-coding";
const account = {id:ACCOUNT, enabled:true, ws_active:true, ws_connected:true, ws_bot_id:"demo-wecom-bot", default_terminal:BOT,
  group_trigger:"mention_only", group_isolation:"per_user", backend:"cli_orchestration"};
const other = {id:"demo-ops",enabled:true,ws_active:true,ws_connected:true,ws_bot_id:"demo-ops-wecom",default_terminal:"bot:demo-ops"};
const prefs = {system_prompt:"你是项目协作助手。先分析，再说明执行结果。",context_dir:"D:/demo/project",output_dir:"D:/demo/output",
  bridge_directives:true,followups_enabled:true,aggregate_turn_replies:true,group_collab:false,reply_context_messages:20,
  reply_context_max_chars:500,wait_timeout_ms:600000,safety_mode:"full",reply_transport:"direct"};
const status = {ok:true,version:DEMO_VERSION,git_sha:"demo-build",selected_account:ACCOUNT,selected_account_enabled:true,accounts:[account,other],
  multi_account:true,ws_active:true,ws_connected:true,ws_bot_id:"demo-wecom-bot",pending_ws_bot_id:null,reconnect_count:0,
  bot_name:"Demo 助手",default_terminal:BOT,backend:"cli_orchestration",group_trigger:"mention_only",group_isolation:"per_user",
  orchestration_from:"demo-bridge",mailbox_title:"demo-bridge",in_flight_turns:1,orca_prefs:prefs,
  task_overview:[[108,"running",DEMO_TIME],[107,"delivered",DEMO_TIME-60],[106,"waiting",DEMO_TIME-120]],
  isolation_warnings:[]};
const targets = {ok:true,data:{bots:[{target:BOT,label:"Demo Coding"},{target:"bot:demo-ops",label:"Demo Ops"},{target:"bot:demo-relay",label:"Demo Relay"}],
  chats:[{target:"chat:demo-relay/demo-group",title:"Demo 项目协作群",label:"Demo 项目协作群",is_group:true,chat_id:"demo-group"}],
  terminals:[{handle:"term_demo",label:"Demo Terminal"}]}};
const metrics = {ok:true,uptime_secs:86400,accounts_total:2,accounts_enabled:2,accounts_connected:2,accounts_reconnecting:0,
  accounts_kicked:0,total_reconnects:0,in_flight_turns:1,outgoing_allowlist_configured:true,
  turns_total:42,turns_succeeded:41,turns_failed:1,turn_failure_rate:1/42,delivery_total:43,delivery_failed:1,delivery_failure_rate:1/43,
  turn_latency_samples:42,turn_p50_ms:12000,turn_p95_ms:36000};
const stats = {ok:true,stats:{total_turns:42,turns_24h:7,sessions:6,received_total:45,processed_total:42,
  delivered_replies:41,routes_canceled:1,routes_total:42,recent_canceled:[],
  daily:Array.from({length:7},(_,i)=>({day:["12-26","12-27","12-28","12-29","12-30","12-31","01-01"][i],received:[4,5,8,6,7,8,7][i],replies:[4,5,7,6,7,7,5][i]}))}};
const filePolicy = {local_roots:["D:/demo/project","D:/demo/output"],remote_roots:[],account_dirs:{[ACCOUNT]:["D:/demo/project"]},
  host_dirs:{"demo-build":["/srv/demo"]},max_file_upload_bytes:20971520};
const DEMO = {
  status,targets,metrics,stats,
  directories:{ok:true,account_id:ACCOUNT,route:{target:BOT,location:"local",host:null,working_dir:"D:/demo/project",directory_source:"orca_bot_workspace"},
    context_dir:prefs.context_dir,local_output_dir:prefs.output_dir,direct_scoped_output:true,
    running_local_roots:["D:/demo/project"],running_remote_roots:[],max_file_bytes:20971520,
    recommendation:"D:/demo/output",recommendation_create:false,check:null,authorization:null},
  sidecarStatus:{ok:true,running:true,mode:"managed",version:DEMO_VERSION,git_sha:"demo-build",pid:12345,url:"http://127.0.0.1:9488"},
  tasks:{ok:true,account:ACCOUNT,page:1,tasks:[
    {id:108,status:"running",target:BOT,updated:DEMO_TIME,started:DEMO_TIME-40,backend:"cli_orchestration",execution:"running",delivery:"pending",
      request:"示例：分析项目结构",progress:{state:"working",observed_tools:3,completed_tools:2,active_tool:"terminal"}},
    {id:107,status:"delivered",target:BOT,updated:DEMO_TIME-60,started:DEMO_TIME-100,finished:DEMO_TIME-60,execution:"completed",delivery:"delivered",receipt:true},
    {id:106,status:"waiting",target:BOT,updated:DEMO_TIME-120,execution:"waiting",delivery:"pending"}]},
  sessions:{ok:true,sessions:[{session_key:"demo:direct:01",orca_session_id:"demo-session-01",bot_alias:"demo-coding",turn_count:12,updated_at:DEMO_TIME},
    {session_key:"demo:group:02",orca_session_id:"demo-session-02",bot_alias:"demo-relay",turn_count:6,updated_at:DEMO_TIME-160},
    {session_key:"demo:direct:03",orca_session_id:"demo-session-03",bot_alias:"demo-ops",turn_count:3,updated_at:DEMO_TIME-360}]},
  filePolicy:{ok:true,running:filePolicy,saved:filePolicy,accounts:[ACCOUNT,"demo-ops"],restart_required:false},
};
const guides = {
  cover:{n:"00",tag:"企业微信 Bridge  /  Orca 插件",headline:"把 Orca 工作流<br>接入<em>企业微信</em>",lead:"在企微私聊或群聊发起任务，Orca 执行后回传结果。用一个原生管理面板配置、观察与恢复。",
    bullets:[["01","接入","扫码绑定与多账号隔离"],["02","执行","Orca Bot / Mail / Direct / 终端"],["03","追踪","任务状态、执行进度与回传记录"]],
    panels:[{tab:"overview",label:"桥接健康与连接状态"}]},
  overview:{n:"01",tag:"开始使用  /  接入账号",headline:"先检查状态，<br>再<em>绑定账号</em>",lead:"概览只看桥接健康与连接，点「管理企微账号」进入账号与路由；新版右下角状态栏展示在线状态。",
    bullets:[["01","确认健康","检查 Bridge 与企微连接"],["02","明确绑定目标","当前账号可扫码绑定；重绑需二次确认"],["03","新增独立账号","只通过企微扫码绑定；扫码成功后才可新增"]],
    panels:[{tab:"accounts",label:"当前账号 / 连接状态与重绑",focus:"#accountCard"},{tab:"accounts",label:"新增账号 / 仅扫码绑定",open:"details:has(#newAcctId)",focus:"details:has(#newAcctId)",pad:true,select:{newAcctId:"demo-new",newAcctBotName:"Demo 新账号",newAcctTarget:"bot:demo-relay"}}]},
  routing:{n:"02",tag:"账号与路由  /  目标配置",headline:"选择<em>投递方式</em>，<br>独立管理 Orca Bot",lead:"每个企微账号拥有独立路由。需要新 Orca Bot 时，在目标配置中发起创建申请，不会自动切换路由。",
    bullets:[["01","选择模式","Mail、Direct 或终端直连"],["02","选择目标","已有 Orca Bot / 终端；可预览通路"],["03","明确审批","创建新 Bot 后确认 Orca 卡片，再选择并保存"]],
    panels:[{tab:"accounts",label:"投递模式与独立的新建 Orca Bot",focus:"#modeGrid",open:"#createBotDetails"}]},
  group:{n:"03",tag:"群协作  /  有明确副作用的配置",headline:"群聊转发，<br><em>按需协作</em>",lead:"复用已有转发 Bot，把企微群消息交给 Orca 群成员协作。只在你明确确认后写入 SOUL、切换当前账号默认路由。",
    bullets:[["01","选转发 Bot","已创建的 Orca Bot"],["02","选目标群","已有群组或手动填写群名"],["03","确认变更","写入 SOUL、切换 Mail 路由、启用群协作"]],
    panels:[{tab:"groups",label:"群协作配置 / 当前账号与已有 Bot",select:{"relayBotSelect":"bot:demo-relay","groupSelect":"Demo 项目协作群"}}]},
  stats:{n:"04",tag:"任务中心  /  进度与恢复",headline:"任务可追踪，<br><em>执行与回传分开看</em>",lead:"按账号、状态或编号查询任务。已确认的本地 Agent 进度会显示工具状态；等待任务可确认取消。",
    bullets:[["01","按编号查询","查看已接收、等待、运行、完成等状态"],["02","观察真实进度","已观察到的工具数，不冒充总进度"],["03","恢复与补充","复制 /detail、/progress、/add 等命令"]],
    panels:[{tab:"tasks",label:"任务明细 / 已确认的本地 Agent 进度",expand:"#taskResults details"}]},
  sessions:{n:"05",tag:"会话与统计  /  运行观察",headline:"跨轮次上下文，<br><em>运行统计</em> 一目了然",lead:"会话记录明确企微会话绑定的 Orca 会话；统计展示处理轮次、回传送达与取消，不把尝试失败混同任务失败。",
    bullets:[["01","会话隔离","私聊 / 群聊分别维护会话"],["02","近七日趋势","接收与回传走势"],["03","核对结果","按会话、任务与送达记录排查"]],
    panels:[{tab:"sessions",label:"独立会话与 Orca 标识"},{tab:"stats",label:"近七日趋势与处理统计"}]},
  agent:{n:"06",tag:"工作目录与文件  /  执行边界",headline:"先发现工作区，<br><em>再配置文件回传</em>",lead:"按当前账号探测 Orca 工作区、本机或远程 SSH，显示推荐目录。实际 Agent 权限和 Bridge 文件回传授权分开配置。",
    bullets:[["01","检测目录","定位当前执行主机及 Orca 工作区"],["02","权限与推荐","选择目录、检测后预填独立账号或主机范围"],["03","显式保存","确认授权范围，安全重启后生效"]],
    panels:[{tab:"directories",label:"工作区发现 / 目录选择",focus:"#dirDiscoveryCard"},{tab:"directories",label:"文件回传权限 / 作用域",focus:"#filePolicyCard",pad:true}]},
};
const files = {cover:"cover.png",overview:"shot-1-overview.png",routing:"shot-2-routing.png",group:"shot-3-group.png",
  stats:"shot-4-stats.png",sessions:"shot-5-sessions.png",agent:"shot-6-agent.png"};

const icon = `<svg xmlns="http://www.w3.org/2000/svg" width="256" height="256" viewBox="0 0 256 256">
<defs><linearGradient id="b" x1="0" y1="0" x2="1" y2="1"><stop stop-color="#162439"/><stop offset="1" stop-color="#0d151f"/></linearGradient>
<linearGradient id="g" x1="0" y1="0" x2="1" y2="1"><stop stop-color="#38e6a3"/><stop offset="1" stop-color="#0fa7d7"/></linearGradient></defs>
<rect width="256" height="256" rx="56" fill="url(#b)"/><path d="M44 58h120a20 20 0 0 1 20 20v62a20 20 0 0 1-20 20H96l-30 26v-26H44a20 20 0 0 1-20-20V78a20 20 0 0 1 20-20z" fill="url(#g)"/>
<path d="m62 96 24 20-24 20" fill="none" stroke="#06131d" stroke-width="13" stroke-linecap="round" stroke-linejoin="round"/><rect x="104" y="126" width="52" height="12" rx="6" fill="#06131d"/>
<circle cx="196" cy="196" r="26" fill="#0d151f" stroke="#38e6a3" stroke-width="7"/><path d="M186 196h20m-8-8 8 8-8 8" fill="none" stroke="#38e6a3" stroke-width="7" stroke-linecap="round" stroke-linejoin="round"/></svg>`;
function html(g) {
  const split=g.panels.length>1;
  const config=JSON.stringify(g.panels).replace(/</g,"\\u003c");
  return `<!doctype html><html lang="zh-CN"><head><meta charset="utf-8"><title>WeComOrca Guide</title><style>
*{box-sizing:border-box} html,body{width:${W}px;height:${H}px;margin:0;overflow:hidden}
body{font-family:"Microsoft YaHei","Segoe UI",sans-serif;background:radial-gradient(ellipse at 10% -10%,#cceeed 0%,transparent 48%),radial-gradient(ellipse at 92% 100%,#cfdcfb 0%,transparent 35%),#f3f7fb;color:#11253a}
.brand{position:absolute;left:64px;top:42px;display:flex;gap:14px;align-items:center;font-size:19px;color:#314358;font-weight:600}
.brand svg{width:45px;height:45px}
.badge{position:absolute;right:64px;top:55px;font-size:15px;font-weight:700;letter-spacing:1.2px;color:#4a616e}
.rule{position:absolute;top:102px;left:64px;right:64px;border-top:1px solid #c0d4d9}
.left{position:absolute;left:64px;top:145px;width:${split?455:535}px}
.kicker{color:#087e68;font-size:17px;font-weight:800;letter-spacing:1px}
h1{font-size:${split?48:55}px;line-height:1.22;letter-spacing:-1.6px;margin:15px 0 24px;font-weight:800}
em{font-style:normal;color:#07806a}
.lead{font-size:21px;line-height:1.65;color:#4a6071;margin:0 0 39px}
.step{display:grid;grid-template-columns:43px 1fr;gap:14px;margin-bottom:24px}
.num{background:#dcf5ed;border:1px solid #afddd0;border-radius:12px;color:#087e68;width:43px;height:43px;display:grid;place-items:center;font-size:16px;font-weight:800}
.step b{font-size:19px;color:#192f43;display:block;margin:0 0 4px}
.step p{font-size:16px;line-height:1.5;color:#4a6071;margin:0}
.frames{position:absolute;top:140px;left:${split?555:635}px;right:64px;bottom:${g.n==="00"?374:104}px;display:grid;gap:16px;grid-template-columns:repeat(${g.panels.length},minmax(0,1fr));align-items:stretch}
.frame{border:1px solid #526374;border-radius:15px;overflow:hidden;box-shadow:0 22px 45px #15334d30;background:#111315;display:flex;flex-direction:column}
.framebar{height:49px;padding:13px 15px;display:flex;align-items:center;gap:7px;color:#dce6f2;background:#252c36;font-size:${split?12:15}px;font-weight:700;flex:none}
.dot{width:8px;height:8px;border-radius:50%;background:#56c88e;display:inline-block}
.framebar span{margin-left:8px;white-space:nowrap;overflow:hidden;text-overflow:ellipsis}
.frame :is(iframe){width:100%;height:100%;border:0;background:#111315}
.workflow{position:absolute;left:635px;right:64px;bottom:104px;height:238px;padding:24px;background:#fff;border:1px solid #bfd6db;border-radius:17px;box-shadow:0 12px 30px #15334d18}.workflow h2{font-size:21px;margin:0 0 24px;color:#17344a}.flow{display:grid;grid-template-columns:1fr auto 1fr auto 1fr;gap:12px;align-items:center}.flow article{border-radius:12px;padding:17px;background:#eef6f5;border:1px solid #d5e8e5;color:#31566a;font-size:16px}.flow article b{display:block;color:#136f5d;font-size:18px;margin-bottom:8px}.flow strong{font-size:28px;color:#179b82}.workflow small{display:block;margin-top:17px;color:#587080;font-size:15px}.note{position:absolute;left:64px;right:64px;bottom:42px;border-top:1px solid #c0d4d9;padding-top:17px;display:flex;justify-content:space-between;color:#5d7380;font-size:15px;letter-spacing:.2px}
.statuschip{display:inline-block;background:#d7f6e7;color:#08684f;border:1px solid #aee4ca;border-radius:100px;padding:8px 15px;font-weight:700}
</style></head><body><div class="brand">${icon} <span>WeComOrca · 用户指南</span></div><div class="badge">GUIDE / ${g.n}</div><div class="rule"></div>
<div class="left"><div class="kicker">${g.tag}</div><h1>${g.headline}</h1><p class="lead">${g.lead}</p>
${g.bullets.map(([num,head,desc])=>`<div class="step"><div class="num">${num}</div><div><b>${head}</b><p>${desc}</p></div></div>`).join("")}
${g.n==="01"?'<span class="statuschip">● 企微: 2/2 在线 · 状态栏示意</span>':""}</div>
<div class="frames">${g.panels.map((p,i)=>`<div class="frame"><div class="framebar"><i class="dot"></i><span>${p.label}</span></div><iframe id="panel${i}" src="/panel"></iframe></div>`).join("")}</div>
${g.n==="00"?`<section class="workflow"><h2>从消息到结果 · 同一个会话</h2><div class="flow"><article><b>企业微信</b>私聊或群聊发任务</article><strong>→</strong><article><b>WeCom Bridge</b>账号路由与任务记录</article><strong>→</strong><article><b>Orca Agent</b>执行并返回结果</article></div><small>结果原路回传企微；配置入口与任务记录均在插件面板内。</small></section>`:""}<div class="note"><span>实际插件界面渲染 · 演示数据 · 未连接任何真实账号</span><span>WeComOrca  /  安装与使用</span></div>
<script>
const configs=${config};
for(let i=0;i<configs.length;i++){
 const frame=document.getElementById("panel"+i),c=configs[i];
 const init=()=>{
   const doc=frame.contentDocument;
   if(!doc)return;
   const btn=doc.querySelector('.tab-btn[data-tab="'+c.tab+'"]');
   if(btn) btn.click();
   const prepare=()=>{
     if(c.open){const details=doc.querySelector(c.open);if(details)details.open=true;}
     for(const [id,val] of Object.entries(c.select||{})){const e=doc.getElementById(id);if(e)e.value=val;}
     if(c.expand){const details=doc.querySelector(c.expand);if(details)details.open=true;}
     if(c.pad)doc.body.style.paddingBottom="760px";
     if(c.focus){const focus=doc.querySelector(c.focus);if(focus)focus.scrollIntoView({block:"start"});}
   };
   setTimeout(prepare,350);setTimeout(prepare,1100);setTimeout(prepare,2600);
 };
 frame.addEventListener("load",init);
 if(frame.contentDocument?.readyState==="complete")init();
}
</script></body></html>`;
}
function fixturePanel() {
  const panel=fs.readFileSync(path.join(PLUGIN,"index.html"),"utf8");
  const mock=`<script>
    const demoResponses=${JSON.stringify(DEMO).replace(/</g,"\\u003c")};
    window.orca={locale:"zh-CN",plugin:{request:async(_name,{action,payload})=>{
      if(!Object.prototype.hasOwnProperty.call(demoResponses,action)) return {ok:false,error:"演示环境：写操作已禁用"};
      return JSON.parse(JSON.stringify(demoResponses[action]));
    }}};
    // Strict synthetic fixture; no host or network requests allowed.
    window.fetch=async()=>{throw Error("fixture network disabled")};
  </script>`;
  return panel.replace("<head>","<head>"+mock);
}
function serverStart(){
 const panel=fixturePanel();
 const server=http.createServer((req,res)=>{
  const url=new URL(req.url,"http://127.0.0.1");
  if(req.method!=="GET"){res.writeHead(405);return res.end("read-only fixture");}
  res.setHeader("Content-Type","text/html;charset=utf-8");
  res.setHeader("Content-Security-Policy","default-src 'self'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; img-src 'self' data:; connect-src 'none'; frame-src 'self';");
  if(url.pathname==="/panel")return res.end(panel);
  if(url.pathname==="/icon")return res.end(`<!doctype html><html><body style="margin:0;overflow:hidden;background:transparent">${icon}</body></html>`);
  const page=guides[url.searchParams.get("id")];
  if(url.pathname==="/guide"&&page)return res.end(html(page));
  res.writeHead(404);res.end("not found");
 });
 return new Promise(resolve=>server.listen(0,"127.0.0.1",()=>resolve(server)));
}
function chromium() {
 const candidates=[process.env.CHROME_PATH,"C:/Program Files/Google/Chrome/Application/chrome.exe","C:/Program Files (x86)/Google/Chrome/Application/chrome.exe","C:/Program Files (x86)/Microsoft/Edge/Application/msedge.exe","C:/Program Files/Microsoft/Edge/Application/msedge.exe"].filter(Boolean);
 const found=candidates.find(p=>fs.existsSync(p));if(!found)throw Error("找不到 Chromium；可设置 CHROME_PATH");return found;
}
function capture(browser,url,out,isIcon=false){
 return new Promise((resolve,reject)=>{
  const tempRoot=path.resolve(os.tmpdir()),profile=fs.mkdtempSync(path.join(tempRoot,"wecom-guide-"));
  const args=["--headless=new","--disable-gpu","--hide-scrollbars","--no-first-run","--no-default-browser-check","--disable-background-networking","--disable-component-update","--lang=zh-CN","--accept-lang=zh-CN,zh",`--user-data-dir=${profile}`,`--window-size=${isIcon?256:W},${isIcon?256:H}`,`--force-device-scale-factor=${isIcon?1:1.25}`,"--virtual-time-budget=9000",...(isIcon?["--default-background-color=00000000"]:[]),`--screenshot=${out}`,url];
  const child=spawn(browser,args,{stdio:["ignore","ignore","pipe"],windowsHide:true});
  let err="";child.stderr.on("data",b=>err+=b.toString());
  const cleanup=()=>{if(path.dirname(path.resolve(profile))===tempRoot&&path.basename(profile).startsWith("wecom-guide-"))try{fs.rmSync(profile,{recursive:true,force:true});}catch{}};
  child.on("error",e=>{cleanup();reject(e)});
  child.on("close",code=>{cleanup();if(code===0&&fs.existsSync(out)){const size=fs.statSync(out).size;const limit=(isIcon?256:out.endsWith("cover.png")?1024:1536)*1024;if(size>limit)reject(Error("Asset exceeds Orca size limit: "+out));else resolve(size)}else reject(Error("Chromium failed: "+code+" "+err.slice(-400)))});
 });
}
const only=(process.argv.find(a=>a.startsWith("--only="))||"").split("=")[1];
const server=await serverStart(),base=`http://127.0.0.1:${server.address().port}`;
try {
 fs.mkdirSync(ASSETS,{recursive:true});const browser=chromium();
 if(only&&!Object.prototype.hasOwnProperty.call(files,only)&&only!=="icon")throw Error("Unknown guide: "+only);
 for(const [id,name] of Object.entries(files)){
  if(only&&id!==only)continue;
  const size=await capture(browser,base+"/guide?id="+id,path.join(ASSETS,name));
  console.log(name,"2000×1250",Math.round(size/1024)+" KiB");
 }
 if(!only||only==="icon")console.log("icon.png","256×256",Math.round(await capture(browser,base+"/icon",path.join(ASSETS,"icon.png"),true)/1024)+" KiB");
} finally { server.close(); }
