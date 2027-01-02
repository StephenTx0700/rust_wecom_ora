"""Packaging contract tests using format-only fake executables (never execute them)."""
import hashlib
import importlib.util
import json
import struct
import subprocess
import sys
import tempfile
import zipfile
from pathlib import Path

sys.dont_write_bytecode = True
ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location("release_package", ROOT / ".github/scripts/package_release.py")
pkg = importlib.util.module_from_spec(spec)
spec.loader.exec_module(pkg)


def fail(fn, contains):
    try:
        fn()
    except ValueError as e:
        assert contains in str(e), str(e)
    else:
        raise AssertionError("Expected rejection: " + contains)


def fixture_binary(path, target):
    h = bytearray(128)
    if target.endswith("windows-msvc"):
        h[:2] = b"MZ"
        struct.pack_into("<I", h, 60, 64)
        h[64:70] = b"PE\0\0\x64\x86"
    elif target.endswith("linux-gnu"):
        h[:6] = b"\x7fELF\x02\x01"
        struct.pack_into("<H", h, 18, 62)
    else:
        h[:4] = b"\xcf\xfa\xed\xfe"
        struct.pack_into("<I", h, 4, 0x0100000C if target.startswith("aarch64") else 0x01000007)
    path.write_bytes(h)
    return path


def test_worker_compatibility(dist, sums):
    # Exact current worker methods are reused, with a synthetic 4-platform catalog.
    js = r"""
import { readFileSync } from "node:fs";
import { pathToFileURL } from "node:url";
import { join } from "node:path";
import assert from "node:assert/strict";
const [worker, sumPath, dist, rawExpected] = process.argv.slice(1);
const expected = JSON.parse(rawExpected);
const { parseSha256Sums, sha256Matches } = await import(pathToFileURL(worker).href);
const text = readFileSync(sumPath, "ascii");
const code = readFileSync(worker, "utf8");
const slice = code.slice(code.indexOf("function resolvePlatformTarget()"), code.indexOf("function getAdminCandidates()"));
const resolve = (platform,arch) => new Function("process",slice+";return resolvePlatformTarget();")({platform,arch});
const names = [["linux","x64"],["win32","x64"],["darwin","x64"],["darwin","arm64"]].map(([p,a])=>{
  const r=resolve(p,a);return "wecom-orca-bridge-"+r.target+r.ext;
});
assert.deepEqual(names.sort(), expected.sort());
for (const name of names) {
  const hash=parseSha256Sums(text,name);
  assert.ok(hash && sha256Matches(readFileSync(join(dist,name)),hash));
}
assert.equal(resolve("linux","arm64"),null);
console.log("Sidecar target names and actual SHA256SUMS parser match all four release formats");
"""
    worker = ROOT / "orca-plugin/worker.js"
    names = [pkg.package_name(t) for t in pkg.TARGETS]
    subprocess.run(["node", "--input-type=module", "-e", js, str(worker), str(sums), str(dist), json.dumps(names)],
                   cwd=ROOT, check=True)


def main():
    version = pkg.version(ROOT)
    tag = f"v{version}"
    assert pkg.version(ROOT, tag) == version
    fail(lambda: pkg.version(ROOT, "v999.0.0"), "Release tag")
    platform_files = pkg.platform_files(ROOT)
    assert all(p in platform_files for p in pkg.LICENSE_DOCS + pkg.PUBLIC_DOCS)
    assert all(p in pkg.standalone_files(ROOT) for p in pkg.LICENSE_DOCS)
    assert all(p in platform_files and p in pkg.standalone_files(ROOT) for p in pkg.skill_files(ROOT))
    assert all("orca-plugin/" + p in platform_files for p in pkg.LICENSE_DOCS)
    assert not any(p.startswith(("data/", "target/", "tests/", "docs/images/", "scripts/shot/")) for p in platform_files)
    assert "config.toml" not in platform_files
    assert all(name in platform_files for name in ("scripts/bridge-common.sh", "scripts/bridge-common.ps1"))
    assert not any(p.endswith(".miora") for p in platform_files)
    pkg.verify_doc_links(platform_files)
    pkg.verify_doc_links(pkg.standalone_files(ROOT))
    with tempfile.TemporaryDirectory(prefix="wecom-package-contract-") as d:
        base = Path(d)
        dist = base / "dist"
        for target in pkg.TARGETS:
            binary = fixture_binary(base / target, target)
            # Only the tests bypass executing their intentionally fake headers.
            artifact = pkg.build_platform(ROOT, dist, target, binary, verify_binary=False)
            assert artifact.name == pkg.package_name(target)
        plugin = pkg.build_plugin(ROOT, dist)
        with zipfile.ZipFile(plugin) as z:
            assert "orca-plugin.json" in z.namelist() and all(p in z.namelist() for p in pkg.LICENSE_DOCS)
            assert all("/" not in p or p.startswith(("assets/", "skills/wecom-orca/")) for p in z.namelist())
        skill = pkg.build_skill(ROOT, dist)
        with zipfile.ZipFile(skill) as z:
            assert set(z.namelist()) == (set(pkg.skill_files(ROOT, "wecom-orca/")) | {"wecom-orca/" + pkg.PROVENANCE})
            assert all(m.compress_type == zipfile.ZIP_STORED for m in z.infolist())
            # The Windows full archive independently contains the same Skill ZIP and installable plugin.
            target = "x86_64-pc-windows-msvc"
            prefix = f"{pkg.PREFIX}-{target}/"
            with zipfile.ZipFile(dist / pkg.package_name(target)) as full:
                assert full.read(prefix + pkg.SKILL_ARCHIVE) == skill.read_bytes()
                for name in pkg.LICENSE_DOCS:
                    assert full.read(prefix + "orca-plugin/" + name) == (ROOT / name).read_bytes()
            unpacked = base / "skill-unpacked"
            z.extractall(unpacked)
        project = base / "agent-project"
        project.mkdir()
        subprocess.run([sys.executable, str(unpacked / "wecom-orca/scripts/install.py"),
                        "--agent", "codex", "--project", str(project)], check=True)
        assert (project / ".agents/skills/wecom-orca/SKILL.md").read_bytes() == (ROOT / "skills/wecom-orca/SKILL.md").read_bytes()
        assert (project / ".agents/skills/wecom-orca/references/directories.md").read_bytes() == (ROOT / "skills/wecom-orca/references/directories.md").read_bytes()
        with zipfile.ZipFile(plugin) as z:
            assert z.read("skills/wecom-orca/references/directories.md") == (ROOT / "skills/wecom-orca/references/directories.md").read_bytes()
        sums = pkg.release_checksums(ROOT, dist, tag)
        entries = dict(line.split("  ", 1)[::-1] for line in sums.read_text().splitlines())
        assert len(entries) == 6
        for filename, expected_sha in entries.items():
            assert hashlib.sha256((dist / filename).read_bytes()).hexdigest() == expected_sha
        test_worker_compatibility(dist, sums)
        wrong = fixture_binary(base / "wrong-arch", "aarch64-apple-darwin")
        with wrong.open("rb") as f:
            fail(lambda: pkg.verify_header(f, "x86_64-apple-darwin"), "Mach-O")
        unexpected = dist / "private-config.toml"
        unexpected.write_text("fake private file")
        fail(lambda: pkg.release_checksums(ROOT, dist, tag), "exactly four")
        unexpected.unlink()
        with zipfile.ZipFile(skill, "a") as z:
            z.writestr("extra.txt", "not public")
        fail(lambda: pkg.release_checksums(ROOT, dist, tag), "Unexpected ZIP")
        # Restore the Skill before separately checking plugin rejection.
        pkg.build_skill(ROOT, dist)
        with zipfile.ZipFile(plugin, "a") as z:
            z.writestr("extra.txt", "not public")
        fail(lambda: pkg.release_checksums(ROOT, dist, tag), "Unexpected ZIP")
    print("Four platform fixtures, standalone plugin/skill, release checksums and package rejection passed")


if __name__ == "__main__":
    main()
