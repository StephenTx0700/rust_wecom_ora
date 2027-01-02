# WeComOrca

[简体中文](README.md)

A bridge between WeCom (Enterprise WeChat) and Orca Agents. Send a task from WeCom and receive its results, images and files in the same conversation.

![WeComOrca](orca-plugin/assets/cover.png)

## Features

- Smart Bot WebSocket connections and self-built app HTTPS callbacks.
- Multiple WeCom accounts, independent Orca routes and group collaboration.
- Task queues, approvals, progress, recovery and result replay.
- Native Orca status bar, management panel, session statistics, Orca workspace discovery and local/SSH file delivery policies.

## Install and run

Install Orca Desktop and its CLI. The plugin requires Orca 1.4.248 or newer.

**Option 1: Full release package (recommended)**

Download the archive for your platform from [GitHub Releases](https://github.com/StephenTx0700/wecom_orca/releases), extract it and enter its root directory:

| Platform | Start |
|---|---|
| Windows | `powershell -ExecutionPolicy Bypass -File scripts\start.ps1` |
| macOS / Linux | `bash scripts/start.sh` |

The first-run wizard pairs your WeCom bot by QR code and helps select an Orca Bot or terminal. Send a private message in WeCom; group messages require an @mention by default.

**Option 2: Orca plugin**

Download and extract `wecom-orca-bridge-orca-plugin.zip`, install the extracted directory in Orca and approve permissions. Open WeCom Bridge and follow the prompts to install, configure and start the bridge. See the [plugin guide](orca-plugin/README.md).

**Option 3: install and manage with an external Agent**

Download and extract the full release for your platform. Import its `skills/wecom-orca/` directory or included `wecom-orca-bridge-skill.zip` into Codex, Cursor, Grok Build or another supported Agent; give the Agent the extracted directory and ask it to install WeComOrca, bind a WeCom account and verify the connection. No second download is needed. Receiving Orca Bots do not need the Skill. See the [Agent Skill guide](docs/agent-skills.en.md).

## Common commands

- `/tasks`: list recent tasks.
- `/progress 12`: observed execution progress for task #12.
- `/cancel 12`: cancel queued work.
- `/stop 12`: stop Bridge waiting and delivery for that task; does not guarantee Agent termination.
- `/resume 12`: recover unsubmitted work; `/resend 12`: resend a stored result without executing again.

Send `/dirs` to view conversation execution location and delivery limits. Administrators can discover workspaces and configure output folders and account/host delivery permissions under Workspace & files; an empty list is not unrestricted access.

See the [user guide](docs/usage.en.md) for account binding, routes, task commands and file delivery.

## Documentation

| Document | Scope |
|---|---|
| [User guide](docs/usage.en.md) | Daily use, accounts, routes, tasks and permissions |
| [Agent Skill](docs/agent-skills.en.md) | Installation, invocation, setup and troubleshooting |
| [Build and deploy](BUILD.en.md) | Development, releases, deployment, rollback and tests |
| [Admin API](docs/admin-api.en.md) | Endpoints, metrics and task states |
| [Architecture](docs/architecture-route-c.md) | Rust Bridge and Orca plugin responsibilities |
| [Live steering design](docs/live-steering-design.md) | Current constraints and design |
| [Windows acceptance](docs/windows-acceptance-20270101.md) | Verified scenarios and remaining acceptance |

## License

[PolyForm Noncommercial 1.0.0](LICENSE). Personal noncommercial use and qualifying organizations may use all features free of charge without trial limits, paid feature locks or software license keys; commercial use requires separate written permission. See [commercial licensing](COMMERCIAL.md), [copyright notice](NOTICE) and [third-party notices](THIRD_PARTY_NOTICES.txt).
