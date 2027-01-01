#!/usr/bin/env python3
"""Generate and check default-release notices from locked Cargo registry sources."""
import argparse
import hashlib
import json
import re
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
REPORT = ROOT / "THIRD_PARTY_NOTICES.txt"
TARGETS = ("x86_64-unknown-linux-gnu", "x86_64-pc-windows-msvc",
           "x86_64-apple-darwin", "aarch64-apple-darwin")
# Changes to the expressions below require license review.
APPROVED = {
    "MIT OR Apache-2.0", "MIT", "Unicode-3.0", "Apache-2.0 OR MIT", "MIT/Apache-2.0",
    "Unlicense OR MIT", "Apache-2.0 OR ISC OR MIT",
    "Apache-2.0 WITH LLVM-exception OR Apache-2.0 OR MIT", "ISC",
    "CDLA-Permissive-2.0", "MIT AND BSD-3-Clause", "Apache-2.0 AND ISC",
    "Apache-2.0 OR BSL-1.0", "BSD-3-Clause", "Apache-2.0",
    "(MIT OR Apache-2.0) AND Unicode-3.0", "BSD-2-Clause OR Apache-2.0 OR MIT",
}
NOTICE = re.compile(r"^(license|licence|copying|copyright|notice|unlicense)([._-]|$)", re.I)


def cargo(*args):
    return subprocess.check_output(["cargo", *args], cwd=ROOT, encoding="utf-8")


def dependencies(target):
    meta = json.loads(cargo("metadata", "--locked", "--filter-platform", target,
                            "--format-version", "1"))
    lines = cargo("tree", "--locked", "--target", target, "-e", "normal,build",
                  "--prefix", "none", "--format", "{p}").splitlines()
    keys = set()
    for line in lines:
        if line.strip():
            match = re.match(r"^([\w.-]+) v([^\s]+)", line)
            if not match:
                raise ValueError(f"Unexpected Cargo tree output: {line}")
            keys.add(match.groups())
    found = {}
    for p in meta["packages"]:
        key = (p["name"], p["version"])
        if key not in keys:
            continue
        if key in found:
            raise ValueError(f"Ambiguous Cargo dependency: {key}")
        found[key] = p
    if keys != found.keys():
        raise ValueError(f"Missing metadata: {keys - found.keys()}")
    own = meta["resolve"]["root"]
    result = {}
    for key, p in found.items():
        if p["id"] == own:
            continue
        if not (p["source"] or "").startswith("registry+"):
            raise ValueError(f"Non-registry dependency requires review: {key}")
        result[key] = p
    return result


def section(key, p):
    expression = p["license"]
    if expression not in APPROVED:
        raise ValueError(f"Unreviewed license {expression!r} for {key}")
    base = Path(p["manifest_path"]).parent
    paths = {f for f in base.rglob("*") if f.is_file() and NOTICE.match(f.name)}
    if p["license_file"]:
        paths.add(base / p["license_file"])
    if not paths:
        raise ValueError(f"No packaged license/notice source: {key}")
    parts = [f"=== {key[0]} {key[1]} ===\n", f"Cargo license expression: {expression}\n",
             f"Source: https://crates.io/crates/{key[0]}/{key[1]}\n"]
    for file in sorted(paths, key=lambda f: f.relative_to(base).as_posix()):
        if not file.resolve().is_relative_to(base.resolve()):
            raise ValueError(f"Notice path escapes crate: {file.name}")
        body = file.read_text(encoding="utf-8-sig").rstrip("\n")
        if not body.strip():
            raise ValueError(f"Empty notice: {file.name}")
        parts.extend((f"\n--- {file.relative_to(base).as_posix()} ---\n", body + "\n"))
    if key[0] == "libsqlite3-sys":
        header = (base / "sqlite3/sqlite3.h").read_text(encoding="utf-8")
        public_domain = header.split("*************************************************************************", 1)[0]
        if "author disclaims copyright" not in public_domain:
            raise ValueError("SQLite notice changed; review source")
        parts.extend(("\n--- sqlite3/sqlite3.h (public-domain notice) ---\n",
                      public_domain.rstrip() + "\n",
                      "SQLite copyright information: https://sqlite.org/copyright.html\n"))
    return "".join(parts) + "\n"


def lock_line():
    return "Cargo.lock SHA256: " + hashlib.sha256((ROOT / "Cargo.lock").read_bytes()).hexdigest() + "\n"


def roster(target, deps):
    return f"Target {target} ({len(deps)} crates):\n" + "\n".join(
        f"{n} {v}" for n, v in sorted(deps)) + "\n\n"


def generate():
    all_deps = {}
    inventories = []
    for target in TARGETS:
        deps = dependencies(target)
        inventories.append(roster(target, deps))
        for k, p in deps.items():
            if k in all_deps and all_deps[k]["id"] != p["id"]:
                raise ValueError(f"Different dependency source for {k}")
            all_deps[k] = p
    header = ("WeComOrca - Third-party notices\n"
              "Default release: normal and build dependencies of the four native targets.\n"
              "Some notices cover upstream bundled or target-inactive source as well.\n"
              "Optional GUI and independently installed Orca/OS components are not included.\n"
              "The standalone JavaScript plugin uses Node built-ins; no Rust binary is bundled in it.\n"
              "Source license terms apply independently of the project's PolyForm license.\n"
              "Regenerate: python .github/scripts/third_party_notices.py\n"
              + lock_line() + f"Unique crates: {len(all_deps)}\n\n")
    return header + "".join(inventories) + "".join(
        section(key, all_deps[key]) for key in sorted(all_deps))


def check_target(target):
    deps = dependencies(target)
    text = REPORT.read_text(encoding="utf-8")
    if lock_line() not in text or roster(target, deps) not in text:
        raise ValueError(f"Third-party inventory changed for {target}; regenerate and review")
    for key, p in sorted(deps.items()):
        if section(key, p) not in text:
            raise ValueError(f"Missing/changed source notice for {key}; regenerate and review")
    print(f"{target}: {len(deps)} dependency notices verified")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--check", action="store_true")
    mode.add_argument("--check-target", choices=TARGETS)
    args = parser.parse_args()
    if args.check_target:
        check_target(args.check_target)
        return
    current = generate()
    if args.check:
        if REPORT.read_text(encoding="utf-8") != current:
            raise ValueError("Third-party notices differ; regenerate and review")
        print("All target inventories and notices verified")
    else:
        REPORT.write_text(current, encoding="utf-8", newline="\n")
        print(f"Wrote {REPORT.name}: {len(current.encode('utf-8'))} bytes")


if __name__ == "__main__":
    main()
