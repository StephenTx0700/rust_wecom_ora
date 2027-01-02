# Workspace and file delivery

Use this workflow when the user asks to find an Orca workspace, choose an output/context directory, grant a directory, or diagnose a blocked file. It is for the external management Agent, not a second delivery channel.

## Identify the actual host and scope

- Verify the running Bridge build (version plus Git SHA), plugin and selected WeCom account. Older builds may not have **Workspace & files / 工作目录与文件** or /dirs; do not guess APIs for an unsupported build. Prefer upgrading to the user-selected compatible release rather than editing live files.
- Save the intended route under Accounts & Routing first. Discover the **running** target in Workspace & files. The reported Orca Bot workspace is metadata, not proof of a shell cwd or an Agent permission.
- Local Windows uses the actual absolute drive/UNC path supported by its filesystem policy (e.g. D:/Work/reports); macOS /Users/me/reports; Linux /home/me/reports. For a verified SSH host, use its own POSIX absolute path (e.g. /srv/reports), not the Bridge's local path or a guessed WSL mapping. Unknown location or remote without verified SSH mapping: stop and identify the host, never fall back to local.
- Private WeCom /dirs shows current conversation scope and limits; group chat does not disclose real paths or global allowlists.

## Choose the correct setting

| User intent | Setting |
|---|---|
| Change Agent's actual workspace or OS access | Orca workspace/Agent permissions, not Bridge file policy |
| Deliver newly generated files in local Direct mode | orca.output_dir: existing safe writable root; Bridge scopes a wecom-sessions/<conversation UUID> subdirectory, not the shared root |
| Read project/context rules | orca.context_dir: local Markdown context, no output authorization and no automatic remote sync |
| Return additional files on Bridge host | Account local override or media.outgoing_allowed_dirs global policy |
| Return files from a verified remote SSH host | Exact host override or media.remote_outgoing_allowed_dirs global policy |
| See current settings | Effective local and remote roots + file size limit; global access is collapsed under advanced |

Account/host overrides replace rather than merge global roots; inherit removes the override. Explicit empty local = conversation-only; explicit empty remote = deny remote delivery. Keep existing effective roots unless asked to replace them. Do not authorize a drive root, HOME root, credential/system paths, links, reparse points or other conversations.

## Configure using the panel

1. Select the account, open Workspace & files, and choose Discover workspace / 检测工作区. Use reported workspace, suggested folder, or enter the intended absolute path; Browse shows a bounded list of ordinary subdirectories. Create suggested directory only if requested; remote creation is limited to wecom-outputs under the verified SSH user's HOME.
2. Check permissions. Local inspect creates and removes a random temporary marker (not a purely read-only action); remote check reports SSH permissions and physical path without writing. This tests Bridge/SSH identity, not the receiving Agent.
3. Choose Set delivery directory / 设为交付目录 for a verified writable local Direct root, Set context / 设为上下文 for a verified local directory, or Add delivery directory / 添加回传目录 for the selected scope. These stage changes, not authorization. Review exact values and existing roots.
4. Save directory settings or the specific file policy scope only after user confirmation. File policy is independent of other settings and takes effect after safe Bridge restart, without auto-restart; verify saved vs running. Drain tasks, restart gracefully using the existing instance's scripts or UI, and check the running policy, route, health and account connectivity. Do not restart for a diagnosis alone.
5. For real acceptance, ask the user for a harmless private test file. Verify exactly one delivery. Check direct output and a tool-default-path copy separately; no automatic arbitrary file copy by the Bridge.

## If a file was produced outside the output directory

Use the scoped path from the actual task (WECOM_FILE_OUTPUT) or an explicitly authorized delivery directory. If the producing tool accepts an output path, set it directly. Otherwise copy only this turn's requested regular artifact into that directory when the Agent has permission; retain the original, do not move/delete/overwrite, collect historical files, or follow links. Verify the final file exists inside that allowed directory. Return one FILE: <actual absolute path> line per file, outside code fences. Never use the original disallowed path, invent a path, or grant more access simply to return a file. Preserve native paths and spaces; remote paths belong to the actual SSH host. If safe copying is unavailable, explain the blocker.

## Headless administrator interface (only if panel unavailable)

Prefer the UI. On the actual Bridge host and only with explicit account/operation scope, consult the matching source's admin API document. Keep the X-Admin-Token local; do not print credentials. The directory endpoint is POST /api/directories:
- discover: account_id and op=discover. Read the actual returned route (target, location, host), recommendation and output scope; this action is not a general remote shell.
- browse/inspect/prepare: also include path and expected_target, expected_location, expected_host (null locally) exactly matching the discover response. Re-discover on stale route error rather than retrying a guessed path. Inspect has the local write test described above; prepare creates only the verified server recommendation. Neither grants authorization.
- GET /api/file-policy reports saved and running policies. A specifically approved POST /api/file-policy uses scope=global (local_roots, remote_roots), scope=account (account, inherit, roots) or scope=host (host, inherit, roots). Preserve unaffected scopes; follow the exact version contract and check restart status. Prefer UI staging for orca.output_dir and orca.context_dir.
- The shipped probe only calls GET /api/metrics; it does not discover directories or change settings. If UI/API is unavailable or unauthorized, return the exact blocker and a host-side plan, not a fabricated result.
