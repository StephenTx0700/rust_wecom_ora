---
name: wecom-orca
description: Install, configure, verify and troubleshoot the WeComOrca bridge and Orca desktop plugin, connect Enterprise WeChat accounts, choose an Orca Agent or Bot route, discover local/SSH workspaces, configure scoped file delivery, and safely manage the local Bridge. Use when a user wants their coding Agent to set up or operate WeComOrca. Use also for 企业微信、企微扫码绑定、Orca Bridge 安装和运维. Do not use for ordinary coding tasks merely received through WeCom.
license: PolyForm-Noncommercial-1.0.0
metadata:
  version: "1.0.2"
---

# Configure and operate WeComOrca

WeComOrca is a Rust service that connects Enterprise WeChat (WeCom) to Orca, plus an Orca plugin for management. The Skill equips an external Agent to assist a user with setup and operations. The Bridge owns message forwarding, routing, approval queues, persistence and delivery. Do not implement those again. Receiving Bots already get mode-aware Prompt/SOUL instructions; no Skill is required on every receiving Agent.

## 1. Identify the environment and goal

- Determine whether the user is asking for installation, new account, routing, troubleshooting, upgrade or a workspace/file policy change. Only act for the explicitly requested local instance, account and destination.
- Verify whether shell/UI access is on the actual Orca host. For a remote Orca host or WSL, verify the selected runtime; IDs belong to that host. A cloud sandbox's localhost is not the user's computer.
- Resolve the actual Orca CLI (prefer the running Orca's CLI over stale PATH copies). Use its help/version and on a local host use explicit `--environment local` where supported. If unavailable, give the user a host-side plan. Do not open the management endpoint to the network.
- Prefer the user's existing Bridge, Orca plugin and config. If given a complete platform package, use its bundled executable, plugin and Skill instead of fetching separate ZIPs. Use the actual extracted root provided by the user. Check for an active instance before installing or starting another. Never assume a new directory or account means the old instance is disposable.

## 2. Use the appropriate workflow

| Goal | Read |
|---|---|
| Install Skill for a supported Agent, determine host and capabilities | [agent compatibility](references/agents.md) |
| Install Orca plugin/Bridge, bind or rebind QR account, start service | [setup](references/setup.md) |
| Choose an Agent, Bot, terminal or isolated group route; configure policies | [routing and configuration](references/routing.md) |
| Discover workspaces, configure output/context/allowlists, diagnose blocked file paths | [directory center](references/directories.md) |
| Inspect health, troubleshoot delivery, upgrade and recover | [operation and recovery](references/operation.md) |
| Explain how already-forwarded messages/files are returned | [message contract](references/message-contract.md) (reference only) |

The fastest path is the existing Orca panel: Overview, Accounts & Routing, Agent & Trigger, Workspace & files, Group Collaboration, Task Center. Use official Orca CLI or panel controls rather than inventing API payloads or editing a running configuration by hand. For version-specific Orca actions, consult `orca skills get orca-cli` and relevant command `--help`; before authorized orchestration mutations consult Orca's current orchestration guide. Do not install additional skills or initiate external actions without the user asking.

## 3. Verification and permissions

- Requires Orca desktop/CLI >=1.4.248. Optional stdlib Python 3.10+ helpers: `scripts/verify_release.py` checks the exact archive digest, and `scripts/probe.py` checks authenticated aggregate health on literal loopback. Neither script changes config or executes a downloaded binary.
- Before a change, identify the intended config/account/route and user's goal. Use the native confirmation process for trusted-worker access, QR scan, rebind, bot creation, group collaboration, permissions, and restart/upgrade. No bypass of QR or approval. One Bot ID connection, one dispatcher per database.
- Prefer health probe for unattended checks. Management token grants broad access; never print it, read unrelated sessions or pass credentials to a cloud Agent. Individual account views/target refresh may reconcile renamed Bots and persist changes; don't label them purely read-only.
- Separate installation, approval, local health, account connectivity, target availability, actual request execution and WeCom reply delivery. Verify each requested stage separately. Ask the user to send a harmless private-chat marker for real E2E; don't post test messages to groups without explicit authorization.
- Report confirmed results, precise blockers, and next user action. Use the actual installed build and capability, not only its version string; older releases may lack Workspace & files. Never claim unsupported live append, hard Agent stop, proactive arbitrary WeCom sending or cross-agent cloud access.

Example requests: "Install and configure WeComOrca for my Codex Bot"; "My Hermes WeCom route is offline"; "Why is a completed task not delivered?"; "Upgrade and check the current Bridge without losing tasks."
