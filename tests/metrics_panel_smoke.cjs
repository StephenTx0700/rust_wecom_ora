// No backend or personal data required: evaluate the actual panel renderer.
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const html = fs.readFileSync(path.join(__dirname, "../orca-plugin/index.html"), "utf8");
new Function(html.split("<script>")[1].split("</script>")[0]);
function element() {
  const el = { style: {}, children: [], appendChild(child) { this.children.push(child); } };
  Object.defineProperty(el, "textContent", {
    get() { return (this.text ?? "") + this.children.map(c => c.textContent).join(""); },
    set(text) { this.text = text; this.children = []; }
  });
  return el;
}
function render(isEnglish, metrics) {
  const bar = element();
  const document = {getElementById: () => bar, createElement: element};
  const fn = new Function("document", "isEnglish", "formatUptime", "formatDurationMs",
    "let lastMetrics; " +
    html.slice(html.indexOf("function formatPct(rate)"), html.indexOf("function renderDoctor(doc)")) +
    ";return renderMetrics;")(document, isEnglish, n => String(n), n => String(n));
  fn(metrics);
  return bar.children.map(n => n.textContent);
}
const recovered = {ok: true, accounts_connected: 1, accounts_enabled: 1,
  turns_total: 1, turns_succeeded: 1, turns_failed: 0, turn_failure_rate: 0,
  delivery_total: 2, delivery_failed: 1, delivery_failure_rate: 0.5};
assert.ok(render(false, recovered).includes("执行失败率: 0.0% (0/1)"));
assert.ok(render(false, recovered).includes("投递尝试失败率: 50.0% (1/2)"));
assert.ok(render(true, recovered).includes("Execution Fail: 0.0% (0/1)"));
assert.ok(render(true, recovered).includes("Delivery Attempt Fail: 50.0% (1/2)"));
assert.ok(!render(true, {ok:true, turns_total:1, turns_cancelled:1}).some(x => x.includes("0/0")));
const media = {...recovered, upload_total:2, upload_failed:1, upload_failure_rate:0.5,
  wecom_media_upload_total:3,wecom_media_upload_failed:0,wecom_media_upload_failure_rate:0};
assert.ok(render(true, media).includes("Orca Sync Fail: 50.0% (1/2)"));
assert.ok(render(true, media).includes("WeCom Media Upload Fail: 0.0% (0/3)"));
assert.ok(render(false, media).includes("企微附件上传失败率: 0.0% (0/3)"));
console.log("Management metrics distinguish execution, delivery and attachment upload attempts");
