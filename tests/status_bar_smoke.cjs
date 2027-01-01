// Test the real worker against the official statusBar.update host shape.
const assert = require("node:assert/strict");
const fs = require("node:fs");
const { pathToFileURL } = require("node:url");
const path = require("node:path");

(async () => {
  const root = path.join(__dirname, "../orca-plugin");
  const manifest = JSON.parse(fs.readFileSync(path.join(root, "orca-plugin.json"), "utf8"));
  const contribution = manifest.contributes.statusBarItems.find(item => item.id === "wecom-connection");
  assert.ok(contribution);
  assert.equal(contribution.alignment || "right", "right");
  assert.equal(contribution.tone, "neutral");

  const { default: activate, deactivate, formatConnectionStatus } =
    await import(pathToFileURL(path.join(root, "worker.js")).href);
  const healthy = {
    ok: true, accounts_total: 2, accounts_enabled: 1,
    accounts_connected: 1, accounts_reconnecting: 0, accounts_kicked: 0,
  };
  const disconnected = { ...healthy, accounts_connected: 0 };
  const reconnecting = { ...disconnected, accounts_reconnecting: 1 };
  const kicked = { ...reconnecting, accounts_kicked: 1 };
  const partial = { ...healthy, accounts_enabled: 2 };
  const disabled = { ...disconnected, accounts_enabled: 0 };
  for (const [metrics, tone] of [
    [healthy, "success"], [disconnected, "danger"], [reconnecting, "warning"],
    [kicked, "danger"], [partial, "warning"], [disabled, "neutral"],
    [null, "neutral"], [{ ...healthy, accounts_connected: 3 }, "neutral"],
    [{ ...healthy, accounts_reconnecting: "0" }, "neutral"], [{ ok: true }, "neutral"],
  ]) {
    const status = formatConnectionStatus(metrics);
    assert.equal(status.tone, tone);
    assert.ok(status.text.length <= 64 && status.tooltip.length <= 256);
  }
  assert.match(formatConnectionStatus(healthy).text, /1\/1/);
  assert.match(formatConnectionStatus(partial).text, /1\/2/);
  assert.match(formatConnectionStatus(reconnecting).text, /0\/1/);
  assert.ok(!formatConnectionStatus({ ok: false, error: "secret-value" }).tooltip.includes("secret-value"));

  const oldFetch = global.fetch, oldSet = global.setTimeout, oldClear = global.clearTimeout;
  const oldUrl = process.env.WECOM_BRIDGE_ADMIN_URL, oldToken = process.env.WECOM_BRIDGE_ADMIN_TOKEN;
  process.env.WECOM_BRIDGE_ADMIN_URL = "http://127.0.0.1:9488";
  process.env.WECOM_BRIDGE_ADMIN_TOKEN = "fake-test-token";
  let next = healthy;
  let requests = 0, pending = null, handlerRegistered = false;
  let deferred = null;
  const updates = [];
  global.fetch = async (url, options) => {
    requests++;
    assert.equal(url, "http://127.0.0.1:9488/api/metrics");
    assert.equal(options.method, "GET");
    assert.equal(options.redirect, "error");
    assert.equal(options.headers["X-Admin-Token"], "fake-test-token");
    assert.ok(options.signal instanceof AbortSignal);
    if (deferred) return deferred.promise;
    if (next instanceof Error) throw next;
    return { ok: true, json: async () => next };
  };
  global.setTimeout = (callback, delay) => {
    assert.equal(delay, 15000);
    assert.equal(pending, null, "Only one refresh may be pending");
    pending = { callback };
    return pending;
  };
  global.clearTimeout = (timer) => { if (pending === timer) pending = null; };
  const orca = {
    panels: { handle(name, handler) {
      handlerRegistered = name === "wecom:action" && typeof handler === "function";
    } },
    host: {
      has(method) { return method === "statusBar.update"; },
      async call(method, params) {
        assert.equal(method, "statusBar.update");
        assert.equal(params.id, contribution.id);
        assert.ok(!JSON.stringify(params).includes("fake-test-token"));
        updates.push(params);
        return { ok: true };
      },
    },
  };
  const settle = () => new Promise(resolve => setImmediate(resolve));
  async function tick() {
    assert.ok(pending);
    const timer = pending;
    pending = null;
    return timer.callback();
  }
  try {
    activate(orca);
    await settle();
    assert.ok(handlerRegistered);
    assert.equal(requests, 1);
    assert.equal(updates.at(-1).tone, "success");
    next = reconnecting;
    await tick();
    assert.equal(updates.at(-1).tone, "warning");
    next = kicked;
    await tick();
    assert.equal(updates.at(-1).tone, "danger");
    next = new Error("network unavailable fake-test-token");
    await tick();
    assert.equal(updates.at(-1).tone, "neutral");
    assert.ok(!updates.at(-1).text.includes("1/1"), "Stale online count must be cleared");
    next = healthy;
    await tick();
    assert.equal(updates.at(-1).tone, "success");
    // Stop during an in-flight update: no stale publication or new timer.
    let resolve;
    deferred = { promise: new Promise(done => { resolve = done; }) };
    const updateCount = updates.length;
    const inFlight = tick();
    await settle();
    assert.equal(pending, null);
    deactivate();
    resolve({ok: true, json: async () => disconnected});
    await inFlight;
    assert.equal(updates.length, updateCount);
    assert.equal(pending, null);
    const oldRequests = requests;
    activate({ host: { has: () => false } });
    await settle();
    assert.equal(requests, oldRequests);
  } finally {
    deactivate();
    global.fetch = oldFetch;
    global.setTimeout = oldSet;
    global.clearTimeout = oldClear;
    if (oldUrl === undefined) delete process.env.WECOM_BRIDGE_ADMIN_URL;
    else process.env.WECOM_BRIDGE_ADMIN_URL = oldUrl;
    if (oldToken === undefined) delete process.env.WECOM_BRIDGE_ADMIN_TOKEN;
    else process.env.WECOM_BRIDGE_ADMIN_TOKEN = oldToken;
  }
  console.log("Native WeCom status bar: online, partial, reconnect, kicked, offline, disabled, unavailable, recovery and lifecycle passed.");
})().catch(error => { console.error(error); process.exitCode = 1; });
