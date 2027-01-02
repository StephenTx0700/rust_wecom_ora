# User guide

[中文](usage.md) · [Home](../README.en.md)

## 1. Connect WeCom

Start the bridge or open WeCom Bridge in Orca. Use the first-run wizard to scan, confirm on the phone and select an Orca target. The native status bar shows enabled account connectivity (refreshes about every 15 seconds); the Overview tab has versions, connections, reconnects and diagnostics.

![Account binding](../orca-plugin/assets/shot-1-overview.png)

Accounts & Routing manages accounts independently:

- Add: enter an account ID, optional name and initial route; scan in WeCom. Submit only after confirmation, without typing Bot ID/Secret.
- Rebind: select the existing account, confirm twice and scan to replace its credentials. Cancel to preserve the existing config.
- Disable: confirm again; credentials, account and history remain available for re-enable.
- Create an Orca Bot: request separately and approve inside Orca. Creation refreshes targets but never switches routes.

Existing self-built HTTPS callback configuration remains supported. QR pairing is for Smart Bots.

## 2. Select a route

| Mode | Use |
|---|---|
| Direct | Local `bot:<name>` Home Chat, request-bound execution status |
| Mail | Remote Bots, group collaboration and specified chats; orchestration and inbox delivery |
| Terminal | An open Orca terminal pane, `term_*` |

Direct falls back to Mail when unavailable. Accounts have separate routes; stable Bot UUIDs support rename reconciliation.

![Routing and Bots](../orca-plugin/assets/shot-2-routing.png)

For group collaboration, select an existing relay Bot and Orca group. Verify the current WeCom account and confirm the SOUL, Mail route and collaboration changes. Manually add the relay Bot to the Orca group; the bridge does not post to the group wall.

![Group setup](../orca-plugin/assets/shot-3-group.png)

## 3. Task commands

Send commands in the original WeCom conversation. Group sessions are per-user by default; shared rooms have administrator restrictions.

| Command | Purpose |
|---|---|
| `/help`, `/status` | Help, current binding and state |
| `/dirs` | Current conversation location and delivery limits; no real paths in groups |
| `/bots`, `/terminals`, `/chats` | List targets |
| `/use bot:name` | Switch target (also terminal or `chat:bot/chat-ID`) |
| `/new` / `/reset` | Reset context; cancel pending unsubmitted work |
| `/tasks` / `/tasks 2` | Recent tasks, next page |
| `/detail 12` / `/progress 12` | Detail and confirmed local Agent tool progress |
| `/queue` / `/next 12` | Inspect queue, prioritize personal queued work |
| `/cancel 12` / `/clearqueue` | Cancel a waiting task or personal queue |
| `/stop 12` | Stop Bridge delivery for the original task, not guaranteed Agent termination |
| `/resume 12` | Recover unsubmitted work; approval may be required again |
| `/retry 12` | Retry definitively rejected work with a preserved request |
| `/resend 12` | Resend a stored result without running the Agent |
| `/add 12 extra request` | Create a linked follow-up, not an in-place update |

Running acknowledgements display the task ID separately and put /progress and /stop on individual lines. A precise stop is offered only for a bound local-direct request; stopping delivery does not confirm Orca termination.

Observed tools are not overall completion percentage. Numbered stop applies only to a bound local-direct request; later work on that target is fenced until terminal evidence. Bare `/stop` or `/cancel` is best-effort session interruption, retaining queued messages. `/steer` is not dispatched; use `/add`.

The session queue holds at most three waiting tasks. Approval-mode tasks submit in ingress order, not card-click order. After a crash, verify unknown accepted work in Orca before retrying; the bridge does not automatically replay it.

![Task center](../orca-plugin/assets/shot-4-stats.png)

Task Center filters by account, state and ID. Explicit running-task detail can read Agent progress; admins can confirm twice to cancel capacity waits. Copy task commands and send them in the originating WeCom conversation.

## 4. File delivery and execution policy

System prompt and execution mode remain under Rules and Agent & Triggers. Open **Workspace & files**, select your WeCom account and save its target under Accounts & routing before discovery.

1. Discover the running route, Orca-reported workspace and effective delivery roots. Orca workspace metadata is not proof of the Agent's shell cwd. Unknown targets and remote environments without a verified SSH mapping cannot be browsed.
2. Enter an absolute path on the selected target (Windows D:/Work/reports, macOS /Users/me/reports, Linux or SSH /srv/reports) or choose the recommendation. Browse bounded, ordinary subdirectories. Creating the suggested dedicated directory is an explicit operation; remote creation is confined to `wecom-outputs` under the verified SSH user's HOME.
3. Check directory permissions. The local explicit write test creates/removes a random marker; remote checks SSH-user permission bits and physical paths without writing. Agent filesystem permissions still depend on Orca and the Agent.
4. Stage a valid writable local Direct artifact root or local context directory, or stage delivery roots for the current account/SSH host while preserving existing effective roots. Review and save explicitly; global permissions are under the collapsed advanced section, with account/host overrides taking precedence. File delivery rules still require a safe restart. Nothing is granted automatically.

Send `/dirs` in the original WeCom conversation to view the location, verified conversation artifact folder and delivery limits. Groups do not expose real paths or administrator-wide lists.

- By default only session attachments and the verified session output scope are allowed. With a valid local-direct `orca.output_dir`, the Agent receives a per-conversation subdirectory, never the shared root.
- Add trusted absolute local or remote POSIX paths as needed. Account/host overrides inherit or replace the list. Explicit empty local roots remain conversation-only; empty remote roots deny remote delivery.
- File policy applies after a safe Bridge restart. The panel distinguishes running from saved policy. Read-only mode is a prompt constraint, not an OS sandbox.
- Save artifacts in the current conversation's dedicated output directory. If a tool uses its own output location, the Agent may copy this turn's artifact into an authorized directory when permitted, retaining the original without overwriting files. Use the absolute path of the actual Windows, macOS, Linux or remote SSH host; the Bridge neither copies arbitrary paths nor expands Agent permissions.
- Send text, images, files and supported voice messages. A Bot returns a file on a separate `FILE: <actual delivery path>` line outside code fences; unsupported transport types are reported.
- File-size, sensitive-path, links and remote validations remain in force. Stored result attachments may expire or fail current policy checks.

![Agent and file permissions](../orca-plugin/assets/shot-6-agent.png)

## 5. Monitoring and troubleshooting

| Situation | Action |
|---|---|
| Offline or displaced connection | Inspect Overview/Doctor; avoid multiple clients using one Bot ID |
| Orca target missing | Start Orca, refresh targets; open a terminal pane for terminal mode |
| Unknown task | Check the original Orca chat and `/detail ID` before retrying |
| Execution succeeded but reply missing | `/resend ID` reuses the stored result |
| File not delivered | Use /dirs to confirm current scope, then check the delivery path, size and running policy; ask the Agent to copy this turn's output if needed |

If a sender name is unavailable, replies show a short ID or abbreviated opaque ID; authentication uses the full ID. Metrics distinguish execution, delivery and media uploads. Database-wide sessions/statistics are administrator views.

![Sessions and statistics](../orca-plugin/assets/shot-5-sessions.png)

See [Build and deploy](../BUILD.en.md) for lifecycle operations. Protect the admin token, config and database.

## 6. Manage WeComOrca with an external Agent

Install the Agent Skill when you want Codex, Cursor or another Agent to assist with setup, account configuration, connection checks or troubleshooting. Receiving Orca Bots do not need another Skill. See the [Agent Skill guide](agent-skills.en.md).
