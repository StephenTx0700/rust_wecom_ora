#!/usr/bin/env python3
"""Marketplace dry-run and publication gates; no network or remote mutation."""
import json
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.dont_write_bytecode = True
sys.path.insert(0, str(ROOT / ".github/scripts"))
import orca_marketplace as market
import package_release as pkg

SOURCE = "StephenTx0700/rust_wecom_orca"
DEST = "StephenTx0700/wecom-orca-plugin"


def reject(fn, text):
    try:
        fn()
    except ValueError as e:
        assert text.lower() in str(e).lower(), str(e)
    else:
        raise AssertionError("Expected rejection: " + text)


def git(root, *args):
    return subprocess.run(["git", *args], cwd=root, check=True, capture_output=True, text=True).stdout.strip()


def main():
    with tempfile.TemporaryDirectory(prefix="wecom-market-test-") as tmp:
        base = Path(tmp)
        out = base / "candidate"
        record = market.write_candidate(ROOT, out, SOURCE, "", allow_dirty=True)
        market.verify_tree(out, record)
        assert (out / "orca-plugin.json").is_file()
        assert (out / "skills/wecom-orca/SKILL.md").is_file()
        assert not any(p.suffix in {".exe", ".dll", ".zip"} for p in out.rglob("*"))
        reject(lambda: market.write_candidate(ROOT, out, SOURCE, "", allow_dirty=True), "already exists")
        reject(lambda: market.current_source(ROOT, SOURCE, "v99.0.0"), "release tag")
        reject(lambda: market.publish_gate("false", "true", SOURCE, DEST, "v1.0.0"), "disabled")
        reject(lambda: market.publish_gate("true", "false", SOURCE, DEST, "v1.0.0"), "confirmed")
        reject(lambda: market.publish_gate("true", "true", SOURCE, SOURCE, "v1.0.0"), "separate")
        reject(lambda: market.publish_gate("true", "true", SOURCE, "other/myrepo", "v1.0.0"), "same publisher")
        reject(lambda: market.publish_gate("true", "true", SOURCE, DEST, "main"), "stable")
        market.publish_gate("true", "true", SOURCE, DEST, "v1.0.0")
        remote = {"full_name": DEST, "private": False, "fork": False,
                  "archived": False, "default_branch": "main", "topics": ["orca-plugin"]}
        market.verify_remote_repo(remote, DEST)
        reject(lambda: market.verify_remote_repo({**remote, "topics": []}, DEST), "topic")
        reject(lambda: market.verify_remote_repo({**remote, "private": True}, DEST), "public")
        release = {"tagName": "v1.0.0", "isDraft": False, "isPrerelease": False, "assets": [
            {"name": n} for n in ({pkg.package_name(t) for t in pkg.TARGETS} |
                                   {pkg.PLUGIN_ARCHIVE, pkg.SKILL_ARCHIVE, "SHA256SUMS.txt"})]}
        market.verify_source_release(release, "v1.0.0")
        reject(lambda: market.verify_source_release({**release, "assets": []}, "v1.0.0"), "required assets")
        reject(lambda: market.verify_source_release({**release, "isDraft": True}, "v1.0.0"), "not published")
        (out / "fake-secret.txt").write_text("synthetic")
        reject(lambda: market.verify_tree(out, record), "unexpected files")
        (out / "fake-secret.txt").unlink()

        # Exercise the exact local snapshot staging path against real temporary Git roots.
        record = {**record, "source_tag": "v1.0.0", "dirty_preview": False}
        (out / market.MARKER).write_text(json.dumps(record), encoding="utf-8")
        target = base / "target"
        target.mkdir()
        git(target, "init", "-b", "main")
        git(target, "config", "core.autocrlf", "false")
        git(target, "config", "user.name", "Test")
        git(target, "config", "user.email", "test@example.invalid")
        market.stage_candidate(out, target, record)
        git(target, "add", "-A")
        git(target, "commit", "-m", "first market snapshot")
        assert (target / "orca-plugin.json").is_file()
        next_out = base / "next"
        shutil.copytree(out, next_out)
        (next_out / "README.md").write_bytes((next_out / "README.md").read_bytes() + b"\nPreview test\n")
        following = {**record, "source_tag": "v1.0.1", "version": "1.0.1",
                     "files": {**record["files"], "README.md": market.digest(next_out / "README.md")}}
        (next_out / market.MARKER).write_text(json.dumps(following), encoding="utf-8")
        market.stage_candidate(next_out, target, following)
        assert b"Preview test" in (target / "README.md").read_bytes()
        target2 = base / "other"
        target2.mkdir()
        git(target2, "init", "-b", "main")
        (target2 / "README.md").write_text("Unrelated")
        git(target2, "add", "README.md")
        reject(lambda: market.stage_candidate(out, target2, record), "not previously managed")
        assert (target2 / "README.md").read_text() == "Unrelated"
    print("Marketplace candidate, source/destination/policy gates, complete release, exact tree and non-overwrite passed")


if __name__ == "__main__":
    main()
