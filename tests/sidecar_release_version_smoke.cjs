const assert = require("node:assert/strict");
const path = require("node:path");
const {pathToFileURL} = require("node:url");
(async () => {
  const {handleAction, pluginReleaseTag, matchingNativeVersion} = await import(pathToFileURL(path.join(__dirname, "../orca-plugin/worker.js")).href);
  const manifest = require("../orca-plugin/orca-plugin.json");
  const tag = "v" + manifest.version;
  assert.equal(pluginReleaseTag(), tag);
  assert.ok(matchingNativeVersion({name:"wecom-orca-bridge",version:manifest.version,git_sha:"abcdef1"},tag));
  assert.ok(!matchingNativeVersion({name:"wecom-orca-bridge",version:"99.0.0",git_sha:"abcdef1"},tag));
  assert.ok(!matchingNativeVersion({name:"other",version:manifest.version,git_sha:"abcdef1"},tag));
  assert.ok(!matchingNativeVersion({name:"wecom-orca-bridge",version:manifest.version,git_sha:"unknown"},tag));
  const saved=global.fetch;
  const seen=[];
  let body={tag_name:"v99.0.0",draft:false,prerelease:false,assets:[]};
  try {
    global.fetch=async (url,opts)=>{
      seen.push(url);
      assert.equal(url,"https://api.github.com/repos/StephenTx0700/rust_wecom_orca/releases/tags/"+tag);
      assert.equal(opts.method,"GET");
      const bytes=Buffer.from(JSON.stringify(body));
      return {status:200,ok:true,headers:{get:()=>null},arrayBuffer:async()=>bytes.buffer.slice(bytes.byteOffset,bytes.byteOffset+bytes.byteLength)};
    };
    assert.equal((await handleAction("sidecarInstall")).ok,false);
    body={tag_name:tag,draft:true,prerelease:false,assets:[]};
    assert.equal((await handleAction("sidecarInstall")).ok,false);
    body={tag_name:tag,draft:false,prerelease:true,assets:[]};
    assert.equal((await handleAction("sidecarInstall")).ok,false);
    body={tag_name:tag,draft:false,prerelease:false,assets:[]};
    assert.equal((await handleAction("sidecarInstall")).ok,false); // no package to install
    assert.equal(seen.length,4);
  } finally {global.fetch=saved;}
  console.log("PASS: exact manifest release tag, draft/prerelease and version mismatch rejected without installing.");
})().catch(e=>{console.error(e);process.exitCode=1;});
