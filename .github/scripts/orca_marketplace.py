#!/usr/bin/env python3
"""Prepare a root-level Orca community plugin and optionally publish its immutable tag."""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import tempfile
from pathlib import Path, PurePosixPath

import package_release as pkg

MARKER = "WECOMORCA_SOURCE.json"
SLUG = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]*/[A-Za-z0-9][A-Za-z0-9_.-]*")
TAG = re.compile(r"v(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)")


def require(ok, message):
    if not ok:
        raise ValueError(message)


def run(*args, cwd=None):
    return subprocess.check_output(args, cwd=cwd, text=True, encoding="utf-8").strip()


def digest(p):
    return hashlib.sha256(p.read_bytes()).hexdigest()


def safe_name(name):
    rel = PurePosixPath(name)
    require(isinstance(name, str) and not rel.is_absolute() and rel.as_posix() == name
            and all(re.fullmatch(r"[A-Za-z0-9_.-]+", part) and part not in (".", "..", ".git")
                    for part in rel.parts), "Unsafe export file path")
    return rel


def current_source(root, repository, tag, *, allow_dirty=False):
    require(SLUG.fullmatch(repository), "source repository must be owner/repo")
    version = pkg.version(root, tag or None)
    require(TAG.fullmatch("v" + version), "marketplace requires vMAJOR.MINOR.PATCH")
    manifest = json.loads(pkg.source(root, "orca-plugin/orca-plugin.json").read_text(encoding="utf-8"))
    require(manifest.get("publisher", "").lower() == repository.split("/")[0].lower(),
            "Source owner and manifest publisher differ")
    require(manifest.get("repository", "").lower() == ("https://github.com/" + repository).lower(),
            "Manifest repository does not match source")
    commit = run("git", "rev-parse", "HEAD", cwd=root)
    dirty = bool(run("git", "status", "--porcelain", cwd=root))
    require(not dirty or (allow_dirty and not tag), "Market candidate requires clean tagged source; only untagged preview may be dirty")
    if tag:
        require(TAG.fullmatch(tag), "Invalid source tag")
        tagged = run("git", "rev-parse", f"refs/tags/{tag}^{{commit}}", cwd=root)
        require(tagged == commit, "Source tag does not point to checked-out commit")
    files = pkg.standalone_files(root)
    pkg.verify_doc_links(files)
    for name in files:
        safe_name(name)
        require(Path(name).suffix.lower() not in {".exe", ".dll", ".so", ".node", ".zip", ".gz", ".tar", ".db"},
                "Binary/archive/runtime file not allowed in marketplace source")
    record = {"schema": 1, "source_repository": repository, "source_commit": commit,
              "source_tag": tag, "version": version, "dirty_preview": dirty,
              "files": {name: digest(p) for name, p in sorted(files.items())}}
    return files, record


def write_candidate(root, out, repository, tag="", *, allow_dirty=False):
    files, record = current_source(root, repository, tag, allow_dirty=allow_dirty)
    require(not out.exists(), "Candidate output already exists; choose a fresh directory")
    out.mkdir(parents=True)
    for name, p in files.items():
        target = out.joinpath(*safe_name(name).parts)
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(p, target)
    (out / MARKER).write_text(json.dumps(record, indent=2, sort_keys=True) + "\n", encoding="utf-8", newline="\n")
    return record


def verify_tree(directory, record, *, ignore_git=False):
    expected = record["files"]
    actual = set()
    for p in directory.rglob("*"):
        rel = p.relative_to(directory)
        if ignore_git and rel.parts[0] == ".git":
            continue
        require(not p.is_symlink(), "Symlinks are forbidden in marketplace tree")
        if p.is_file():
            actual.add(rel.as_posix())
    require(actual == set(expected) | {MARKER}, "Marketplace tree has missing or unexpected files")
    for name, sha in expected.items():
        rel = safe_name(name)
        require(digest(directory.joinpath(*rel.parts)) == sha, f"Marketplace file mismatch: {name}")
    require(json.loads((directory / MARKER).read_text(encoding="utf-8")) == record, "Marketplace provenance mismatch")


def publish_gate(requested, policy, source, destination, tag):
    require(requested == "true", "Marketplace publication disabled")
    require(policy == "true", "Orca acceptance of this licensing model has not been confirmed")
    require(SLUG.fullmatch(source) and SLUG.fullmatch(destination or ""), "Set a dedicated owner/repo destination")
    require(destination.lower() != source.lower() and
            destination.split("/")[0].lower() == source.split("/")[0].lower(),
            "Destination must be a separate repository under the same publisher")
    require(TAG.fullmatch(tag or ""), "Publication requires a stable source release tag")


def verify_remote_repo(info, destination):
    require(info.get("full_name", "").lower() == destination.lower()
            and info.get("private") is False and info.get("fork") is False
            and info.get("archived") is False and info.get("default_branch") == "main",
            "Destination must be a public, non-fork, active repository with main as default")
    require("orca-plugin" in info.get("topics", []),
            "Add the orca-plugin topic to the dedicated destination after policy confirmation")


def verify_source_release(info, tag):
    assets = {a.get("name") for a in info.get("assets", [])}
    expected = {pkg.package_name(t) for t in pkg.TARGETS} | {pkg.PLUGIN_ARCHIVE, pkg.SKILL_ARCHIVE, "SHA256SUMS.txt"}
    require(info.get("tagName") == tag and info.get("isDraft") is False
            and info.get("isPrerelease") is False and expected <= assets,
            "Source GitHub Release is not published with all required assets")


def stage_candidate(candidate, target, record):
    verify_tree(candidate, record)
    tracked = set(filter(None, run("git", "ls-files", cwd=target).splitlines()))
    if tracked:
        require(MARKER in tracked, "Target not previously managed; refusing to overwrite existing content")
        old = json.loads((target / MARKER).read_text(encoding="utf-8"))
        require(old.get("schema") == 1 and old.get("source_repository", "").lower() == record["source_repository"].lower()
                and not old.get("dirty_preview") and TAG.fullmatch(old.get("source_tag", "")),
                "Existing target provenance is not a published snapshot")
        require(tracked == set(old["files"]) | {MARKER}, "Unexpected tracked target files")
        verify_tree(target, old, ignore_git=True)
        for name in set(old["files"]) - set(record["files"]):
            target.joinpath(*safe_name(name).parts).unlink()
    else:
        require(not any(p.name != ".git" for p in target.iterdir()), "Target is not an empty dedicated repository")
    for name in set(record["files"]) | {MARKER}:
        rel = safe_name(name)
        dst = target.joinpath(*rel.parts)
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(candidate.joinpath(*rel.parts), dst)
    verify_tree(target, record, ignore_git=True)


def publish(root, candidate, source, tag, destination):
    publish_gate(os.getenv("PUBLISH_TO_MARKETPLACE"), os.getenv("ORCA_MARKETPLACE_POLICY_CONFIRMED"),
                 source, destination, tag)
    require(os.getenv("GH_TOKEN"), "Missing dedicated marketplace token")
    _, record = current_source(root, source, tag)
    verify_tree(candidate, record)
    info = json.loads(run("gh", "api", f"repos/{destination}"))
    verify_remote_repo(info, destination)
    release = json.loads(run("gh", "release", "view", tag, "--repo", source,
                             "--json", "tagName,isDraft,isPrerelease,assets"))
    verify_source_release(release, tag)
    # Never use the source repository's remote, and never force-update or delete a tag.
    remote = f"https://github.com/{destination}.git"
    with tempfile.TemporaryDirectory(prefix="wecom-market-publish-") as temp:
        target = Path(temp)
        run("git", "init", "-b", "main", cwd=target)
        run("git", "remote", "add", "origin", remote, cwd=target)
        auth = ("git", "-c", "credential.helper=", "-c", "credential.helper=!gh auth git-credential")
        refs = run(*auth, "ls-remote", "--heads", "--tags", "origin", cwd=target)
        names = {line.split()[-1] for line in refs.splitlines()}
        require(f"refs/tags/{tag}" not in names and f"refs/tags/{tag}^{{}}" not in names,
                "Version tag already exists; choose a new release version")
        if names:
            require("refs/heads/main" in names, "Destination has refs but no main branch")
            run(*auth, "fetch", "origin", "refs/heads/main:refs/remotes/origin/main", cwd=target)
            run("git", "checkout", "-B", "main", "refs/remotes/origin/main", cwd=target)
        stage_candidate(candidate, target, record)
        run("git", "add", "-A", cwd=target)
        run("git", "-c", "user.name=github-actions[bot]", "-c",
            "user.email=41898282+github-actions[bot]@users.noreply.github.com",
            "commit", "-m", f"Publish WeComOrca {tag}", cwd=target)
        run("git", "tag", tag, cwd=target)
        run(*auth, "push", "--atomic", "origin", "HEAD:refs/heads/main", f"refs/tags/{tag}", cwd=target)
        print(f"Published {destination} {tag}: {run('git','rev-parse','HEAD',cwd=target)}")
        print(f"Check community indexing: https://orca.dev/plugins/{destination}")


def main():
    p = argparse.ArgumentParser(description=__doc__)
    modes = p.add_subparsers(dest="mode", required=True)
    prep = modes.add_parser("prepare")
    prep.add_argument("--out-dir", required=True, type=Path)
    prep.add_argument("--source-repository", required=True)
    prep.add_argument("--source-tag", default="")
    prep.add_argument("--allow-dirty-preview", action="store_true")
    pub = modes.add_parser("publish")
    pub.add_argument("--candidate", required=True, type=Path)
    pub.add_argument("--source-repository", required=True)
    pub.add_argument("--source-tag", required=True)
    pub.add_argument("--destination", required=True)
    args = p.parse_args()
    if args.mode == "prepare":
        record = write_candidate(pkg.ROOT, args.out_dir, args.source_repository, args.source_tag,
                                 allow_dirty=args.allow_dirty_preview)
        verify_tree(args.out_dir, record)
        print(f"Marketplace candidate prepared for {record['version']} from {record['source_commit']}; no publication")
    else:
        publish(pkg.ROOT, args.candidate, args.source_repository, args.source_tag, args.destination)


if __name__ == "__main__":
    main()
