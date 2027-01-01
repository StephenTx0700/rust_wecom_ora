// Exercise the actual panel's Bot creation workflow without Orca, accounts or a network.
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const html = fs.readFileSync(path.join(__dirname, "../orca-plugin/index.html"), "utf8");
new Function(html.match(/<script>([\s\S]*?)<\/script>/)[1]);
const accounts = html.slice(html.indexOf('id="panel-accounts"'), html.indexOf('<!-- /panel-accounts -->'));
const groups = html.slice(html.indexOf('id="panel-groups"'), html.indexOf('<!-- /panel-groups -->'));
for (const id of ["createBotDetails", "newBotNameInput", "createViaBotSelect", "createBotBtn", "createBotMsg"]) {
  assert.ok(accounts.includes('id="' + id + '"'), id + " must be on Accounts & Routing");
  assert.ok(!groups.includes('id="' + id + '"'), id + " must not be on Groups");
}
assert.ok(groups.includes('id="openCreateBotBtn"'));
assert.ok(groups.includes('id="relayBotSelect"'));
assert.ok(groups.includes('id="groupSelect"'));
assert.ok(groups.includes('id="setupBtn"'));
assert.match(html, /getElementById\("openCreateBotBtn"\)\.addEventListener\("click", openCreateBot\)/);

const cases = [];
const createCode = html.slice(html.indexOf("    function openAccounts()"), html.indexOf("    function endPairFlow()"));
function harness({ name = "new-bot", via = "bot:existing", existing = ["bot:existing"], fail = false, noTargets = false } = {}) {
  const elements = {
    createBotDetails: {open: false},
    newBotNameInput: {value: name, focus() { this.focused = true; }},
    createViaBotSelect: {value: via},
    createBotMsg: {textContent: ""},
    createBotBtn: {disabled: false},
    targetSelect: {value: "bot:unsaved", dataset: {current: "bot:persisted"}},
  };
  let tabClicked = false, scheduled = null;
  const calls = [], rendered = [];
  let discovered = existing;
  const document = {
    querySelector(selector) {
      assert.equal(selector, '.tab-btn[data-tab="accounts"]');
      return { click() { tabClicked = true; } };
    },
    getElementById(id) {
      assert.ok(elements[id], "Unexpected DOM element " + id);
      return elements[id];
    },
  };
  async function invoke(action, payload) {
    calls.push({action, payload});
    if (action === "targets") return noTargets ? {ok:false} : {ok:true, data:{bots:discovered.map(target=>({target}))}};
    if (action === "createBot") return fail ? {ok:false, error:"mock rejection"} : {ok:true, via_bot:via};
    throw new Error("Unexpected side effect: " + action);
  }
  function renderTargets(result) {
    rendered.push(result);
    // Simulate the real renderer's persisted/current pointer preference.
    elements.targetSelect.value = elements.targetSelect.dataset.current || elements.targetSelect.value;
  }
  function schedule(fn, delay) {
    assert.equal(delay, 3000);
    scheduled = fn;
    return fn;
  }
  function unschedule() { scheduled = null; }
  const api = new Function("document","invoke","renderTargets","setTimeout","clearTimeout","selectedAccount","t",
    "let createSeq=0, createPollTimer=null; " + createCode + "\nreturn {openCreateBot, createBridgeBot};")(
      document, invoke, renderTargets, schedule, unschedule, "ops-test", value => value);
  return { ...api, elements, calls, rendered,
    setDiscovered(list) { discovered = list; },
    get tabClicked() { return tabClicked; },
    async poll() { assert.ok(scheduled); const fn=scheduled; scheduled=null; await fn(); },
    hasPoll() { return scheduled !== null; } };
}
(async () => {
  const h=harness();
  h.openCreateBot();
  assert.ok(h.tabClicked && h.elements.createBotDetails.open && h.elements.newBotNameInput.focused);
  await h.createBridgeBot();
  assert.deepEqual(h.calls.map(c=>c.action), ["targets","createBot"]);
  const payload=h.calls[1].payload;
  assert.equal(payload.account_id,"ops-test");
  assert.equal(payload.bot_name,"new-bot");
  assert.equal(payload.via_bot,"bot:existing");
  assert.ok(payload.purpose && !payload.group_name && !payload.relay_bot);
  assert.match(h.elements.createBotMsg.textContent,/Create bot/);
  assert.equal(h.elements.createBotBtn.disabled,true);
  // A second click while awaiting approval must not issue another request.
  await h.createBridgeBot();
  assert.equal(h.calls.length,2);
  await h.poll();
  assert.equal(h.hasPoll(),true);
  assert.equal(h.rendered.length,0);
  h.setDiscovered(["bot:existing","bot:new-bot"]);
  await h.poll();
  assert.equal(h.hasPoll(),false);
  assert.equal(h.elements.createBotBtn.disabled,false);
  assert.ok(h.elements.createBotMsg.textContent.includes("new-bot"));
  assert.equal(h.rendered.length,1);
  assert.equal(h.elements.targetSelect.value,"bot:unsaved");
  assert.equal(h.elements.targetSelect.dataset.current,"bot:persisted");
  assert.ok(h.calls.every(c=>["targets","createBot"].includes(c.action)));
  for(const opts of [
    {name:""}, {name:"not valid"},
    {existing:["bot:existing","bot:new-bot"]},
    {existing:[]}, {existing:["bot:another"]}, {noTargets:true},
  ]) {
    const invalid=harness(opts);
    await invalid.createBridgeBot();
    assert.ok(!invalid.calls.some(c=>c.action==="createBot"));
    assert.equal(invalid.elements.createBotBtn.disabled,false);
    assert.equal(invalid.hasPoll(),false);
  }
  const failed=harness({fail:true});
  await failed.createBridgeBot();
  assert.equal(failed.hasPoll(),false);
  assert.equal(failed.elements.createBotBtn.disabled,false);
  assert.ok(failed.elements.createBotMsg.textContent.includes("mock rejection"));
  const timedOut=harness();
  await timedOut.createBridgeBot();
  for(let i=0;i<61;i++) await timedOut.poll();
  assert.equal(timedOut.hasPoll(),false);
  assert.equal(timedOut.elements.createBotBtn.disabled,false);
  assert.ok(!timedOut.calls.some(c=>c.action==="setupOrchestration"));
  console.log("Accounts & Routing Bot creation, confirmation, group jump, target refresh, preserved drafts, duplicate/error/timeout cases passed.");
})().catch(err => { console.error(err); process.exitCode=1; });
