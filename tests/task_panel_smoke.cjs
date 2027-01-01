// Run with node tests/task_panel_smoke.cjs. No backend or user data required.
const assert = require("node:assert/strict");
const html = require("node:fs").readFileSync(require("node:path").join(__dirname,"../orca-plugin/index.html"), "utf8");
new Function(html.split("<script>")[1].split("</script>")[0]);
const nodes = {};
function element() {
  return {
    style: {}, dataset: {}, value: "", children: [],
    append(child) { this.children.push(child); },
    replaceChildren() { this.children = []; },
    querySelectorAll() { return this.children.filter(x => x.open); },
    add() {}, contains() { return false; },
    classList: {contains() { return true; }}
  };
}
const document = {getElementById: id => nodes[id] ??= element(), createElement: element};
let refresh, calls = 0, state = "waiting";
async function invoke(action, payload) {
  assert.equal(payload.account,"ops");
  if (action === "cancelWaiting") {
    assert.equal(payload.id, 21);
    calls++;
    state = "cancelled";
    return {ok:true};
  }
  assert.equal(action,"tasks");
  return {ok:true, account:"ops", page:2, tasks:[{id:21,status:state,
    progress: state==="running" && payload.id==="21" ?
      {state:"working",observed_tools:5,completed_tools:3,active_tool:"terminal"} : undefined}]};
}
const load = new Function("document","Option","invoke","isEnglish","selectedAccount","setInterval","setTimeout",
  html.slice(html.indexOf("const taskLabels"),html.indexOf("function renderTasks(st)"))+";return loadTasks;"
)(document,function(){},invoke,true,"ops",fn=>{refresh=fn;},()=>{});
(async () => {
  await load(2);
  const row = () => nodes.taskResults.children[0];
  assert.equal(nodes.tasksPrev.disabled,false);
  row().open = true;
  refresh();
  await new Promise(resolve=>setImmediate(resolve));
  assert.equal(row().open,true);
  const button = row().children.find(el=>el.textContent==="Cancel waiting task");
  await button.onclick();
  assert.equal(calls,0);
  await button.onclick();
  assert.equal(calls,1);
  assert.match(row().children[0].textContent,/Cancelled/);
  state="running";
  nodes.taskNumber.value="21";
  await load(1);
  assert.ok(row().children.some(el=>el.textContent?.includes("Agent working")));
  assert.ok(row().children.some(el=>el.textContent?.includes("not total task progress")));
  assert.ok(row().children.some(el=>el.textContent?.includes("Current tool: terminal")));
  assert.ok(row().children.some(el=>el.textContent==="/progress 21"));
  console.log("Task panel refresh, cancellation and scoped Agent progress passed");
})().catch(error=>{console.error(error);process.exitCode=1;});
