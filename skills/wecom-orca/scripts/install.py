#!/usr/bin/env python3
# Copy only shipped skill files to an explicitly selected agent scope.
import argparse
import os
import shutil
import sys
from pathlib import Path

NAME = "wecom-orca"
SOURCE = Path(__file__).resolve().parents[1]
FILES = ("SKILL.md", "LICENSE", "NOTICE", "references/setup.md",
         "references/operation.md", "references/agents.md", "references/routing.md",
         "references/message-contract.md", "references/directories.md", "scripts/probe.py", "scripts/install.py", "scripts/verify_release.py", "scripts/release_signature.mjs")
AGENT_ROOTS = {"codex": ".agents", "cursor": ".cursor", "grok-build": ".cursor",
               "claude": ".claude", "gemini": ".gemini", "opencode": ".agents",
               "codebuddy": ".codebuddy", "trae": ".trae", "qoder": ".qoder", "qoder-cn": ".qoder",
               "universal": ".agents", "hermes": ""}


def install(base, agent):
    directory = AGENT_ROOTS[agent]
    dest = base / directory / "skills" / NAME
    if any(p.is_symlink() for p in (base, dest.parent.parent, dest.parent, dest)):
        raise ValueError("symlink_destination")
    if any(not (SOURCE / f).is_file() or (SOURCE / f).is_symlink() for f in FILES):
        raise ValueError("incomplete_skill")
    if dest.exists():
        actual = {p.relative_to(dest).as_posix() for p in dest.rglob("*") if p.is_file() or p.is_symlink()}
        if actual == set(FILES) and all(not (dest/f).is_symlink() and (dest/f).read_bytes() == (SOURCE/f).read_bytes() for f in FILES):
            return dest
        raise ValueError("existing_skill_differs; back it up and update manually")
    dest.mkdir(parents=True, exist_ok=False)
    for name in FILES:
        out = dest / name
        out.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(SOURCE / name, out)
    return dest


def main():
    p = argparse.ArgumentParser(description="Install the complete WeComOrca Agent Skill")
    p.add_argument("--agent", required=True, choices=tuple(AGENT_ROOTS))
    scope = p.add_mutually_exclusive_group(required=True)
    scope.add_argument("--project", type=Path)
    scope.add_argument("--user", action="store_true")
    a = p.parse_args()
    if a.agent == "hermes":
        if not a.user:
            p.error("Hermes uses an existing user profile; select --user and HERMES_HOME if needed")
        base = Path(os.environ.get("HERMES_HOME", str(Path.home() / ".hermes"))).expanduser()
        if not base.is_absolute():
            p.error("HERMES_HOME must be an absolute profile path")
    else:
        base = Path.home() if a.user else a.project
    if not base.is_dir():
        p.error("project directory must exist")
    try:
        dest = install(base.resolve(), a.agent)
    except (OSError, ValueError) as e:
        p.error(str(e))
    print(f"Installed: {dest}")
    bundle = SOURCE.parent.parent
    if (bundle / "orca-plugin/orca-plugin.json").is_file() and any(
            (bundle / name).is_file() for name in ("wecom-orca-bridge.exe", "wecom-orca-bridge")):
        print(f"Full bundle: {bundle}")
        print("Give this extracted folder to the external Agent for configuration; no additional download required.")
    print("Reload the agent; no Orca plugin or Bridge configuration was changed.")


if __name__ == "__main__":
    main()
