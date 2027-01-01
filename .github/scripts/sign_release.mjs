// CI signing is opt-in. No private key is generated, embedded or written out.
// The externally configured trusted public key must match the private key.
import { createPrivateKey, createPublicKey, createHash, sign } from "node:crypto";
import { existsSync, lstatSync, writeFileSync, renameSync } from "node:fs";
import { join } from "node:path";
import { MANIFEST, SIGNATURE, EXPECTED_ASSETS, validateManifest, publicKey,
  keyId, readRegular, verifySignedManifest } from "../../skills/wecom-orca/scripts/release_signature.mjs";

function require(ok, error) { if (!ok) throw new Error(error); }
try {
  const [dist, tag, ...rest] = process.argv.slice(2);
  require(dist && tag && !rest.length, "usage_sign_release_DIST_TAG");
  const manifestPath = join(dist, MANIFEST), signaturePath = join(dist, SIGNATURE);
  require(!existsSync(signaturePath), "signature_already_exists");
  const bytes = readRegular(manifestPath);
  const m = validateManifest(JSON.parse(bytes.toString("utf8")), tag, false);
  const sums = readRegular(join(dist, "SHA256SUMS.txt")).toString("ascii");
  const expectedSums = [...EXPECTED_ASSETS].sort()
    .map(name => m.assets[name].sha256 + "  " + name + "\n").join("");
  require(sums === expectedSums, "release_checksum_manifest_mismatch");
  // Verify the bytes that will be published, including the exact asset sizes.
  for (const name of EXPECTED_ASSETS) {
    const path = join(dist, name);
    const s = lstatSync(path);
    require(s.size === m.assets[name].size, "release_asset_size_mismatch");
    require(createHash("sha256").update(readRegular(path, 150 * 1024 * 1024)).digest("hex") ===
      m.assets[name].sha256, "release_asset_hash_mismatch");
  }
  const signingRequired = process.env.WECOMORCA_RELEASE_SIGNING_REQUIRED || "false";
  require(["true", "false"].includes(signingRequired), "invalid_signing_policy");
  const privatePem = process.env.WECOMORCA_RELEASE_SIGNING_KEY;
  const publicPem = process.env.WECOMORCA_RELEASE_SIGNING_PUBLIC_KEY;
  if (!privatePem) {
    require(signingRequired !== "true" && !publicPem, "required_release_signing_key_missing");
    console.log("Release provenance is UNSIGNED (checksum-only). Signing has not been configured.");
  } else {
    require(m.source_state === "clean" && m.channel === "release", "not_clean_release_source");
    const trusted = publicKey(publicPem);
    const privateKey = createPrivateKey(privatePem);
    require(privateKey.asymmetricKeyType === "ed25519" &&
      keyId(createPublicKey(privateKey)) === keyId(trusted), "configured_signing_key_mismatch");
    m.signature = { status: "signed", algorithm: "Ed25519", key_id: keyId(trusted) };
    const signedBytes = Buffer.from(JSON.stringify(m, null, 2) + "\n", "utf8");
    const signature = Buffer.from(sign(null, signedBytes, privateKey).toString("base64") + "\n", "ascii");
    verifySignedManifest(signedBytes, signature, trusted, tag);
    writeFileSync(signaturePath, signature, { flag: "wx" });
    writeFileSync(manifestPath + ".partial", signedBytes, { flag: "wx" });
    renameSync(manifestPath + ".partial", manifestPath);
    console.log("Signed release manifest: Ed25519, trusted key ID " + m.signature.key_id);
  }
} catch (error) {
  const code = typeof error?.message === "string" && /^[a-z_]+$/.test(error.message)
    ? error.message : "release_signing_failed";
  console.error(code); // never emit signing material / raw crypto diagnostics
  process.exitCode = 1;
}
