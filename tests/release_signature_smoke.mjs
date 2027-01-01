import assert from "node:assert/strict";
import { mkdtempSync, writeFileSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createHash, generateKeyPairSync } from "node:crypto";
import { spawnSync } from "node:child_process";
import { EXPECTED_ASSETS, MANIFEST, SIGNATURE, publicKey, verifySignedManifest, verifyAsset }
  from "../skills/wecom-orca/scripts/release_signature.mjs";

const dir = mkdtempSync(join(tmpdir(), "wecom-sign-test-"));
try {
  // Ephemeral test keys only: never persisted or distributed.
  const pair = generateKeyPairSync("ed25519");
  const other = generateKeyPairSync("ed25519");
  const pem = pair.publicKey.export({type:"spki",format:"pem"});
  const priv = pair.privateKey.export({type:"pkcs8",format:"pem"});
  const m = {schema:1, product:"wecom-orca", repository:"https://github.com/StephenTx0700/wecom_orca",
    version:"1.0.0", tag:"v1.0.0", git_sha_full:"a".repeat(40), channel:"release",
    source_state:"clean", license:"PolyForm-Noncommercial-1.0.0", signature:{status:"unsigned"}, assets:{}};
  for (const name of EXPECTED_ASSETS) {
    const bytes=Buffer.from(name);
    writeFileSync(join(dir,name),bytes);
    m.assets[name]={sha256:createHash("sha256").update(bytes).digest("hex"),size:bytes.length};
  }
  writeFileSync(join(dir,"SHA256SUMS.txt"), [...EXPECTED_ASSETS].sort().map(n=>m.assets[n].sha256+"  "+n+"\n").join(""));
  const manifestPath=join(dir,MANIFEST), sigPath=join(dir,SIGNATURE);
  const restore = () => writeFileSync(manifestPath,JSON.stringify(m));
  restore();
  const run=(required,key,pub)=>spawnSync(process.execPath,[".github/scripts/sign_release.mjs",dir,m.tag],
    {env:{...process.env,WECOMORCA_RELEASE_SIGNING_REQUIRED:required,
       WECOMORCA_RELEASE_SIGNING_KEY:key,WECOMORCA_RELEASE_SIGNING_PUBLIC_KEY:pub},encoding:"utf8"});
  assert.equal(run("false","","").status,0);
  assert.equal(run("true","","").status,1);
  assert.equal(run("true",priv,other.publicKey.export({type:"spki",format:"pem"})).status,1);
  m.source_state="dirty"; restore(); assert.equal(run("true",priv,pem).status,1);
  m.source_state="clean"; restore(); assert.equal(run("true",priv,pem).status,0);
  const bytes=readFileSync(manifestPath), sig=readFileSync(sigPath), trusted=publicKey(pem);
  const good=verifySignedManifest(bytes,sig,trusted,m.tag);
  const [asset]=EXPECTED_ASSETS;
  assert.equal(verifyAsset(good,asset,m.assets[asset].sha256,m.assets[asset].size).verification,"signature_verified");
  assert.throws(()=>verifySignedManifest(bytes,sig,other.publicKey,m.tag));
  assert.throws(()=>verifySignedManifest(bytes,sig,trusted,"v2.0.0"));
  const forged=JSON.parse(bytes); forged.git_sha_full="b".repeat(40);
  assert.throws(()=>verifySignedManifest(Buffer.from(JSON.stringify(forged)),sig,trusted,m.tag));
  assert.throws(()=>verifyAsset(good,asset,"0".repeat(64),m.assets[asset].size));
  assert.throws(()=>verifyAsset(good,asset,m.assets[asset].sha256,0));
  assert.throws(()=>verifySignedManifest(bytes,Buffer.from(""),trusted,m.tag));
  console.log("Ed25519 signing policy / independent trust / tamper rejection: passed");
} finally { rmSync(dir,{recursive:true,force:true}); }
