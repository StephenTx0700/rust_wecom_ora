#!/usr/bin/env python3
"""Release archive builder/validator. Only explicitly allowlisted public files."""
from __future__ import annotations
import argparse
import hashlib
import json
import os
import posixpath
import re
import shutil
import stat
import struct
import subprocess
import tarfile
import tempfile
import tomllib
import zipfile
import zlib
from pathlib import Path, PurePosixPath
from urllib.parse import unquote, urlsplit

ROOT = Path(__file__).resolve().parents[2]
PREFIX = "wecom-orca-bridge"
PROVENANCE = "BUILD_PROVENANCE.json"
RELEASE_PROVENANCE = "RELEASE_PROVENANCE.json"
RELEASE_SIGNATURE = "RELEASE_PROVENANCE.sig"
REPOSITORY = "https://github.com/StephenTx0700/wecom_orca"
PLUGIN_ARCHIVE = f"{PREFIX}-orca-plugin.zip"
SKILL_ARCHIVE = f"{PREFIX}-skill.zip"
SKILL_DIR = "skills/wecom-orca"
SKILL_FILES = ("SKILL.md", "LICENSE", "NOTICE", "references/setup.md",
               "references/operation.md", "references/agents.md", "references/routing.md",
               "references/message-contract.md", "references/directories.md", "scripts/install.py", "scripts/probe.py", "scripts/verify_release.py", "scripts/release_signature.mjs")
MAX_ARCHIVE = 150 * 1024 * 1024
TARGETS = {
    "x86_64-unknown-linux-gnu": "tar.gz",
    "x86_64-pc-windows-msvc": "zip",
    "x86_64-apple-darwin": "tar.gz",
    "aarch64-apple-darwin": "tar.gz",
}
LICENSE_DOCS = ("LICENSE", "NOTICE", "COMMERCIAL.md", "THIRD_PARTY_NOTICES.txt")
PUBLIC_DOCS = (
    *LICENSE_DOCS, "README.md", "README.en.md", "BUILD.md", "BUILD.en.md",
    "docs/architecture-route-c.md", "docs/live-steering-design.md",
    "docs/windows-acceptance-20270101.md",
    "docs/usage.md", "docs/usage.en.md", "docs/admin-api.md", "docs/admin-api.en.md",
    "docs/agent-skills.md", "docs/agent-skills.en.md",
)
DEPLOY_SCRIPTS = (
    "scripts/bridge-common.ps1", "scripts/bridge-common.sh",
    "scripts/start.ps1", "scripts/stop.ps1", "scripts/deploy.ps1",
    "scripts/start.sh", "scripts/stop.sh", "scripts/deploy.sh",
    "scripts/deploy-macos.sh", "scripts/install-systemd.sh",
    "scripts/install-macos-launchd.sh", "scripts/wecom-orca-bridge.service",
)
PLUGIN_FILES = ("orca-plugin.json", "worker.js", "index.html", "README.md")


def require(ok, message):
    if not ok:
        raise ValueError(message)


def source(root, name):
    rel = PurePosixPath(name)
    require(not rel.is_absolute() and ".." not in rel.parts, f"Unsafe path: {name}")
    p = root.joinpath(*rel.parts)
    require(p.is_file() and not p.is_symlink() and p.resolve().is_relative_to(root.resolve()),
            f"Missing/non-regular public file: {name}")
    return p


def version(root, tag=None):
    cargo = tomllib.loads(source(root, "Cargo.toml").read_text(encoding="utf-8"))["package"]
    plugin = json.loads(source(root, "orca-plugin/orca-plugin.json").read_text(encoding="utf-8"))
    require(cargo.get("license") == "PolyForm-Noncommercial-1.0.0" and not cargo.get("license-file"),
            "Project license metadata mismatch")
    require(source(root, "LICENSE").read_text(encoding="utf-8").startswith("# PolyForm Noncommercial License 1.0.0\n"),
            "Project LICENSE must be the standard license text")
    require(source(root, "NOTICE").read_text(encoding="utf-8").startswith("Required Notice:"),
            "Missing project copyright notice")
    lock_hash = hashlib.sha256(source(root, "Cargo.lock").read_bytes()).hexdigest()
    notices = source(root, "THIRD_PARTY_NOTICES.txt").read_text(encoding="utf-8")
    require(f"Cargo.lock SHA256: {lock_hash}\n" in notices, "Third-party notices do not match Cargo.lock")
    v = cargo["version"]
    require(cargo["name"] == PREFIX and plugin["version"] == v,
            f"Cargo/Orca versions differ: {v} != {plugin.get('version')}")
    require(plugin.get("license") == cargo["license"], "Plugin license metadata mismatch")
    skill = source(root, SKILL_DIR + "/SKILL.md").read_text(encoding="utf-8")
    require(skill.startswith("---\nname: wecom-orca\n") and f'version: "{v}"' in skill.split("---", 2)[1],
            "Skill name or version mismatch")
    if tag is not None:
        require(tag == f"v{v}", f"Release tag must be v{v}; got {tag}")
    return v


def png_size(p):
    b = p.read_bytes()
    require(b[:8] == b"\x89PNG\r\n\x1a\n", f"Not a PNG: {p.name}")
    offset, dimensions, seen_end = 8, None, False
    while offset + 12 <= len(b):
        n = struct.unpack_from(">I", b, offset)[0]
        end = offset + n + 12
        require(end <= len(b), f"Truncated PNG: {p.name}")
        kind, payload = b[offset+4:offset+8], b[offset+8:offset+8+n]
        crc = struct.unpack_from(">I", b, offset+8+n)[0]
        require(zlib.crc32(kind + payload) & 0xffffffff == crc, f"Invalid PNG CRC: {p.name}")
        require(kind not in (b"tEXt", b"zTXt", b"iTXt"), f"Unexpected PNG text metadata: {p.name}")
        if offset == 8:
            require(kind == b"IHDR" and n == 13, f"Missing PNG IHDR: {p.name}")
            dimensions = struct.unpack_from(">II", payload)
        offset = end
        if kind == b"IEND":
            seen_end = True
            break
    require(dimensions and seen_end and offset == len(b), f"Incomplete PNG: {p.name}")
    return dimensions


def plugin_files(root):
    d = root / "orca-plugin"
    require(not d.is_symlink() and d.resolve().is_relative_to(root.resolve()), "Plugin directory escapes repository")
    m = json.loads(source(d, "orca-plugin.json").read_text(encoding="utf-8"))
    require(m.get("manifestVersion") == 2 and m.get("main") == "worker.js", "Invalid plugin entry")
    shots = m.get("screenshots", [])
    require(isinstance(shots, list) and 1 <= len(shots) <= 6, "Invalid screenshot count")
    refs = [(m["icon"], 128, 128, 256, True), (m["cover"]["path"], 800, 500, 1024, False)]
    refs += [(s["path"], 1280, 800, 1536, False) for s in shots]
    files = {p: source(d, p) for p in PLUGIN_FILES}
    for name, min_w, min_h, max_kib, square in refs:
        require(isinstance(name, str) and re.fullmatch(r"assets/[a-zA-Z0-9._-]+\.png", name),
                f"Invalid manifest image path: {name}")
        require(name not in files, f"Repeated image: {name}")
        p = source(d, name)
        require(p.stat().st_size <= max_kib * 1024, f"Image too large: {name}")
        w, h = png_size(p)
        require(w >= min_w and h >= min_h and (not square or w == h), f"Bad image dimensions: {name}")
        files[name] = p
    for panel in m.get("contributes", {}).get("panels", []):
        require(panel.get("entry") in files, f"Unpackaged panel entry: {panel.get('entry')}")
    return files


def skill_files(root, prefix=SKILL_DIR + "/"):
    d = root / SKILL_DIR
    files = {name: source(d, name) for name in SKILL_FILES}
    require(files["LICENSE"].read_bytes() == source(root, "LICENSE").read_bytes(), "Skill LICENSE mismatch")
    require(files["NOTICE"].read_text(encoding="utf-8").splitlines()[0] ==
            source(root, "NOTICE").read_text(encoding="utf-8").splitlines()[0], "Skill NOTICE mismatch")
    return {prefix + name: path for name, path in files.items()}


def standalone_files(root):
    return {**plugin_files(root), **{name: source(root, name) for name in LICENSE_DOCS}, **skill_files(root)}


def platform_files(root):
    files = {p: source(root, p) for p in (*PUBLIC_DOCS, *DEPLOY_SCRIPTS, "config.example.toml")}
    # The bundled plugin can be installed directly from the full release.
    files.update({f"orca-plugin/{name}": p for name, p in plugin_files(root).items()})
    files.update({f"orca-plugin/{name}": source(root, name) for name in LICENSE_DOCS})
    files.update(skill_files(root))
    return files


def verify_doc_links(files):
    for name, p in files.items():
        if not name.endswith(".md"):
            continue
        for link in re.findall(r"\]\(([^)]+)\)", p.read_text(encoding="utf-8")):
            parsed = urlsplit(link.strip().strip("<>"))
            if parsed.scheme or parsed.netloc or not parsed.path:
                continue
            path = posixpath.normpath(posixpath.join(posixpath.dirname(name), unquote(parsed.path)))
            require(path in files, f"Broken packaged doc link: {name} -> {link}")


def binary_name(target):
    return PREFIX + (".exe" if TARGETS[target] == "zip" else "")


def package_name(target):
    return f"{PREFIX}-{target}.{TARGETS[target]}"


def verify_header(f, target):
    f.seek(0)
    h = f.read(64)
    require(len(h) == 64, f"Truncated binary: {target}")
    if target.endswith("windows-msvc"):
        require(h[:2] == b"MZ", "Not a Windows PE")
        offset = struct.unpack_from("<I", h, 60)[0]
        require(64 <= offset <= 1024 * 1024, "Invalid PE offset")
        f.seek(offset)
        require(f.read(6) == b"PE\0\0\x64\x86", "Not a Windows x86_64 PE")
    elif target.endswith("linux-gnu"):
        require(h[:6] == b"\x7fELF\x02\x01" and struct.unpack_from("<H", h, 18)[0] == 62,
                "Not a Linux x86_64 ELF")
    else:
        cpu = 0x0100000C if target.startswith("aarch64") else 0x01000007
        require(h[:4] == b"\xcf\xfa\xed\xfe" and struct.unpack_from("<I", h, 4)[0] == cpu,
                f"Not a matching Mach-O: {target}")


def source_provenance(root, target, profile):
    v = version(root)
    commit = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip()
    require(re.fullmatch(r"[a-f0-9]{40}", commit), "Invalid Git commit")
    state = "dirty" if subprocess.check_output(["git", "status", "--porcelain"], cwd=root, text=True).strip() else "clean"
    channel = os.environ.get("WECOMORCA_BUILD_CHANNEL", "local")
    require(channel in {"local", "preview", "release"}, "Invalid build channel")
    require(channel != "release" or state == "clean", "Release provenance requires a clean source checkout")
    return {
        "schema": 1, "product": "wecom-orca", "version": v, "git_sha_full": commit,
        "target": target, "channel": channel, "profile": profile, "source_state": state,
        "source_id": f"wecom-orca/{v}/{commit}/{target}/{channel}/{profile}/{state}",
        "repository": REPOSITORY, "license": "PolyForm-Noncommercial-1.0.0",
        "edition": "public", "activation_required": False, "verification": "self_reported",
    }


def write_provenance(root, directory, target, profile):
    path = directory / f"{target}-{profile}.json"
    path.write_text(json.dumps(source_provenance(root, target, profile), indent=2, sort_keys=True) + "\n",
                    encoding="utf-8", newline="\n")
    return path


def verify_native(root, binary, expected_version, target):
    sha = subprocess.check_output(["git", "rev-parse", "--short", "HEAD"], cwd=root, text=True).strip()
    with tempfile.TemporaryDirectory(prefix="wecom-version-") as cwd:
        result = subprocess.run([str(binary.resolve()), "--version", "--json"], cwd=cwd,
                                check=True, capture_output=True, text=True, encoding="utf-8", timeout=15)
    info = json.loads(result.stdout)
    require(info.get("version") == expected_version and info.get("git_sha") == sha,
            f"Binary provenance mismatch: expected {expected_version}/{sha}; --version JSON differs")
    require(info.get("name") == PREFIX and info.get("provenance") == source_provenance(root, target, "release"),
            "Binary full source/target/channel/profile provenance mismatch")


def sha256(f):
    return hashlib.file_digest(f, "sha256").hexdigest()


def executable(name):
    return PurePosixPath(name).name == PREFIX or name.endswith(".sh")


def verify_archive(path, files, fmt, target=None):
    require(path.is_file() and not path.is_symlink() and 0 < path.stat().st_size <= MAX_ARCHIVE,
            f"Missing/oversized archive: {path.name}")
    expected = set(files)
    member = f"{PREFIX}-{target}/{binary_name(target)}" if target else None
    def check(name, f):
        if name == member:
            verify_header(f, target)
            f.seek(0)
        actual = sha256(f)
        if files[name] is not None:
            with files[name].open("rb") as original:
                require(actual == sha256(original), f"Archive content mismatch: {path.name}/{name}")
    if fmt == "zip":
        with zipfile.ZipFile(path) as z:
            require(set(z.namelist()) == expected and len(z.namelist()) == len(expected),
                    f"Unexpected ZIP content: {path.name}")
            for info in z.infolist():
                require(not info.is_dir() and not stat.S_ISLNK(info.external_attr >> 16),
                        f"Non-regular ZIP member: {info.filename}")
                require(info.file_size <= MAX_ARCHIVE, f"Oversized ZIP member: {info.filename}")
                require(files[info.filename] is None or info.file_size == files[info.filename].stat().st_size,
                        f"Invalid ZIP member size: {info.filename}")
                with z.open(info) as f:
                    check(info.filename, f)
    else:
        with tarfile.open(path, "r:gz") as tar:
            members = tar.getmembers()
            require({m.name for m in members} == expected and len(members) == len(expected),
                    f"Unexpected tar content: {path.name}")
            for m in members:
                require(m.isfile() and (not executable(m.name) or m.mode & 0o111 == 0o111),
                        f"Non-regular/non-executable tar member: {m.name}")
                require(m.size <= MAX_ARCHIVE, f"Oversized tar member: {m.name}")
                require(files[m.name] is None or m.size == files[m.name].stat().st_size,
                        f"Invalid tar member size: {m.name}")
                with tar.extractfile(m) as f:
                    check(m.name, f)


def write_archive(out, files, fmt, target=None, *, zip_compression=zipfile.ZIP_DEFLATED):
    out.parent.mkdir(parents=True, exist_ok=True)
    temp = out.with_suffix(out.suffix + ".partial")
    require(not temp.exists(), f"Stale partial archive: {temp.name}")
    try:
        if fmt == "zip":
            with zipfile.ZipFile(temp, "x", compression=zip_compression, compresslevel=6) as z:
                for name, p in sorted(files.items()):
                    info = zipfile.ZipInfo(name)
                    info.compress_type = zip_compression
                    info.create_system = 3
                    info.external_attr = (stat.S_IFREG | (0o755 if executable(name) else 0o644)) << 16
                    with p.open("rb") as f, z.open(info, "w") as dest:
                        shutil.copyfileobj(f, dest)
        else:
            with tarfile.open(temp, "x:gz", format=tarfile.PAX_FORMAT) as tar:
                for name, p in sorted(files.items()):
                    info = tarfile.TarInfo(name)
                    info.size = p.stat().st_size
                    info.mode = 0o755 if executable(name) else 0o644
                    with p.open("rb") as f:
                        tar.addfile(info, f)
        verify_archive(temp, files, fmt, target)
        temp.replace(out)
    except Exception:
        temp.unlink(missing_ok=True)
        raise


def build_platform(root, out_dir, target, binary, *, verify_binary=True):
    v = version(root)
    files = platform_files(root)
    verify_doc_links(files)
    require(binary.is_file() and not binary.is_symlink(), "Missing/non-regular executable")
    with binary.open("rb") as f:
        verify_header(f, target)
    if verify_binary:
        verify_native(root, binary, v, target)
    files[binary_name(target)] = binary
    prefix = f"{PREFIX}-{target}/"
    out = out_dir / package_name(target)
    # Include the exact same small standalone Skill ZIP for GUI import.
    with tempfile.TemporaryDirectory(prefix="wecom-packed-skill-") as tmp:
        tmp = Path(tmp)
        files[SKILL_ARCHIVE] = build_skill(root, tmp)
        files[PROVENANCE] = write_provenance(root, tmp, target, "release")
        files[f"orca-plugin/{PROVENANCE}"] = write_provenance(root, tmp, "any", "plugin")
        write_archive(out, {prefix + name: p for name, p in files.items()}, TARGETS[target], target)
    return out


def build_plugin(root, out_dir):
    version(root)
    files = standalone_files(root)
    verify_doc_links(files)
    out = out_dir / PLUGIN_ARCHIVE
    with tempfile.TemporaryDirectory(prefix="wecom-plugin-provenance-") as tmp:
        files[PROVENANCE] = write_provenance(root, Path(tmp), "any", "plugin")
        write_archive(out, files, "zip")
    return out


def build_skill(root, out_dir):
    version(root)
    files = skill_files(root, "wecom-orca/")
    verify_doc_links(files)
    out = out_dir / SKILL_ARCHIVE
    # Store entries uncompressed for byte-identical output from different native CI hosts.
    with tempfile.TemporaryDirectory(prefix="wecom-skill-provenance-") as tmp:
        files["wecom-orca/" + PROVENANCE] = write_provenance(root, Path(tmp), "any", "skill")
        write_archive(out, files, "zip", zip_compression=zipfile.ZIP_STORED)
    return out


def release_checksums(root, dist, tag):
    version(root, tag)
    platform, plugin = platform_files(root), standalone_files(root)
    verify_doc_links(platform)
    verify_doc_links(plugin)
    skill = skill_files(root, "wecom-orca/")
    verify_doc_links(skill)
    expected = {package_name(t) for t in TARGETS} | {PLUGIN_ARCHIVE, SKILL_ARCHIVE}
    require(dist.is_dir() and {p.name for p in dist.iterdir()} - {"SHA256SUMS.txt", RELEASE_PROVENANCE} == expected,
            "Release must contain exactly four platform archives, one plugin ZIP and one skill ZIP")
    # Re-derive archive source stamps here to reject mixed-source artifacts.
    with tempfile.TemporaryDirectory(prefix="wecom-release-provenance-") as tmp:
        tmp = Path(tmp)
        skill["wecom-orca/" + PROVENANCE] = write_provenance(root, tmp, "any", "skill")
        plugin[PROVENANCE] = write_provenance(root, tmp, "any", "plugin")
        verify_archive(dist / SKILL_ARCHIVE, skill, "zip")
        platform[SKILL_ARCHIVE] = dist / SKILL_ARCHIVE
        platform[f"orca-plugin/{PROVENANCE}"] = plugin[PROVENANCE]
        for target, fmt in TARGETS.items():
            prefix = f"{PREFIX}-{target}/"
            platform[PROVENANCE] = write_provenance(root, tmp, target, "release")
            files = {prefix + name: p for name, p in platform.items()}
            files[prefix + binary_name(target)] = None
            verify_archive(dist / package_name(target), files, fmt, target)
        verify_archive(dist / PLUGIN_ARCHIVE, plugin, "zip")
    assets = {}
    for name in sorted(expected):
        with (dist / name).open("rb") as f:
            assets[name] = {"sha256": sha256(f), "size": (dist / name).stat().st_size}
    sums = dist / "SHA256SUMS.txt"
    manifest = dist / RELEASE_PROVENANCE
    require(not sums.is_symlink() and not manifest.is_symlink(), "Refusing a symbolic-link release manifest")
    sums.write_text("".join(f"{a['sha256']}  {name}\n" for name, a in assets.items()), encoding="ascii", newline="\n")
    source_info = source_provenance(root, "any", "release")
    metadata = {
        "schema": 1, "product": "wecom-orca", "version": source_info["version"], "tag": tag,
        "repository": REPOSITORY, "git_sha_full": source_info["git_sha_full"],
        "source_state": source_info["source_state"], "channel": source_info["channel"],
        "license": source_info["license"], "assets": assets,
        "signature": {"status": "unsigned"},
    }
    manifest.write_text(json.dumps(metadata, indent=2, sort_keys=True) + "\n", encoding="utf-8", newline="\n")
    return sums


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    v = sub.add_parser("version")
    v.add_argument("--tag")
    p = sub.add_parser("platform")
    p.add_argument("--target", choices=TARGETS, required=True)
    p.add_argument("--binary", type=Path)
    p.add_argument("--out-dir", type=Path, default=Path("dist"))
    p = sub.add_parser("plugin")
    p.add_argument("--out-dir", type=Path, default=Path("dist"))
    p = sub.add_parser("skill")
    p.add_argument("--out-dir", type=Path, default=Path("dist"))
    p = sub.add_parser("checksums")
    p.add_argument("--dist-dir", type=Path, default=Path("dist"))
    p.add_argument("--tag", required=True)
    args = parser.parse_args()
    if args.command == "version":
        print(version(ROOT, args.tag))
    elif args.command == "platform":
        binary = args.binary or ROOT / "target" / args.target / "release" / binary_name(args.target)
        print(build_platform(ROOT, args.out_dir, args.target, binary))
    elif args.command == "plugin":
        print(build_plugin(ROOT, args.out_dir))
    elif args.command == "skill":
        print(build_skill(ROOT, args.out_dir))
    else:
        print(release_checksums(ROOT, args.dist_dir, args.tag).read_text(encoding="ascii"), end="")


if __name__ == "__main__":
    main()
