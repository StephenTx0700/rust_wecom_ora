// Local Ed25519 release verification. Never fetches a key from a release,
// contacts a service, or reads user identifiers. The trust root is external.
import { createHash, createPublicKey, verify } from "node:crypto";
import { readFileSync, lstatSync } from "node:fs";
import { pathToFileURL } from "node:url";

export const REPOSITORY = "https://github.com/StephenTx0700/wecom_orca";
export const MANIFEST = "RELEASE_PROVENANCE.json";
export const SIGNATURE = "RELEASE_PROVENANCE.sig";
export const EXPECTED_ASSETS = new Set([
  "wecom-orca-bridge-x86_64-unknown-linux-gnu.tar.gz",
  "wecom-orca-bridge-x86_64-pc-windows-msvc.zip",
  "wecom-orca-bridge-x86_64-apple-darwin.tar.gz",
  "wecom-orca-bridge-aarch64-apple-darwin.tar.gz",
  "wecom-orca-bridge-orca-plugin.zip",
  "wecom-orca-bridge-skill.zip",
]);
const MAX_ARCHIVE = 150 * 1024 * 1024;
const SHA256 = /^[a-f0-9]{64}$/;
function require(ok, error) { if (!ok) throw new Error(error); }

export function readRegular(file, limit = 1024 * 1024) {
  const s = lstatSync(file);
  require(s.isFile() && !s.isSymbolicLink() && s.size > 0 && s.size <= limit,
    "invalid_release_verification_file");
  return readFileSync(file);
}

export function validateManifest(m, expectedTag, requireSigned = true) {
  require(m && m.schema === 1 && m.product === "wecom-orca" &&
    m.repository === REPOSITORY && m.license === "PolyForm-Noncommercial-1.0.0" &&
    typeof m.version === "string" && /^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)$/.test(m.version) &&
    typeof expectedTag === "string" && m.tag === expectedTag && expectedTag === "v" + m.version &&
    typeof m.git_sha_full === "string" && /^[a-f0-9]{40}$/.test(m.git_sha_full),
    "invalid_release_manifest_identity");
  require(m.assets && typeof m.assets === "object" && !Array.isArray(m.assets) &&
    Object.keys(m.assets).length === EXPECTED_ASSETS.size &&
    [...EXPECTED_ASSETS].every(name => {
      const a = m.assets[name];
      return a && SHA256.test(a.sha256) && Number.isSafeInteger(a.size) && a.size > 0 && a.size <= MAX_ARCHIVE;
    }), "invalid_release_manifest_assets");
  if (requireSigned) {
    require(m.source_state === "clean" && m.channel === "release", "not_clean_release_source");
    require(m.signature?.status === "signed" && m.signature.algorithm === "Ed25519" &&
      SHA256.test(m.signature.key_id), "unsigned_or_invalid_release_signature_metadata");
  } else {
    require(m.signature?.status === "unsigned", "release_already_signed_or_invalid");
  }
  return m;
}

export function publicKey(pem) {
  const text = Buffer.isBuffer(pem) ? pem.toString("utf8") : pem;
  require(typeof text === "string" && text.trim().startsWith("-----BEGIN PUBLIC KEY-----") &&
    text.trim().endsWith("-----END PUBLIC KEY-----"), "trusted_public_key_must_be_spki_pem");
  const key = createPublicKey(text);
  require(key.asymmetricKeyType === "ed25519", "trusted_public_key_must_be_ed25519");
  return key;
}
export function keyId(key) {
  return createHash("sha256").update(key.export({ type: "spki", format: "der" })).digest("hex");
}

export function verifySignedManifest(bytes, signatureBytes, trustedKey, expectedTag) {
  const manifest = validateManifest(JSON.parse(bytes.toString("utf8")), expectedTag);
  const fingerprint = keyId(trustedKey);
  require(fingerprint === manifest.signature.key_id, "untrusted_signing_key");
  const encoded = signatureBytes.toString("ascii").trim();
  require(/^[A-Za-z0-9+/]{86}==$/.test(encoded), "invalid_signature_encoding");
  const signature = Buffer.from(encoded, "base64");
  require(signature.length === 64 && signature.toString("base64") === encoded &&
    verify(null, bytes, trustedKey, signature), "release_signature_invalid");
  return { manifest, key_id: fingerprint };
}

export function verifyAsset(result, assetName, sha256, size) {
  const a = result.manifest.assets[assetName];
  require(EXPECTED_ASSETS.has(assetName) && a && SHA256.test(sha256) &&
    a.sha256 === sha256 && a.size === size, "signed_asset_mismatch");
  return { ok: true, verification: "signature_verified", key_id: result.key_id,
    tag: result.manifest.tag, git_sha_full: result.manifest.git_sha_full };
}

if (process.argv[1] && import.meta.url === pathToFileURL(process.argv[1]).href) {
  try {
    const [manifest, signature, key, tag, name, hash, rawSize, ...rest] = process.argv.slice(2);
    require(!rest.length && rawSize && /^[1-9][0-9]*$/.test(rawSize), "invalid_signature_verification_arguments");
    const result = verifySignedManifest(readRegular(manifest), readRegular(signature, 256),
      publicKey(readRegular(key, 16384)), tag);
    console.log(JSON.stringify(verifyAsset(result, name, hash, Number(rawSize))));
  } catch (error) {
    // Never print keys, signed bytes, inputs, or OpenSSL diagnostics.
    const code = typeof error?.message === "string" && /^[a-z_]+$/.test(error.message)
      ? error.message : "release_signature_verification_failed";
    console.log(JSON.stringify({ ok: false, error: code }));
    process.exitCode = 1;
  }
}
