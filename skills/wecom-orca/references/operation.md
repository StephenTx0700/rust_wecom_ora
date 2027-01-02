# Operation and recovery

## Read-only health

Run on the local Orca host (not in a cloud shell). Use the exact discovery file for the user's instance, normally data/admin.json beside the configuration, or the managed ~/.wecom-orca-bridge/admin.json:

    python scripts/probe.py --admin-file <absolute-admin-json> --config <absolute-config-toml>

The probe only reads the explicitly selected discovery file and GET /api/metrics through loopback, without printing its token or raw response. A successful response confirms its recorded PID/version/build and aggregate health, not real WeCom delivery. A missing discovery file or PID mismatch is not a reason to start another instance automatically. No proxy, no redirects, no remote admin access.

Use the panel's Overview for connection details and task center for per-task status. The account and target GET endpoints may reconcile Bot rename and save config; the probe does not call them. Do not read the Bridge or Orca SQLite databases directly. See [routing](routing.md) for scoped configuration changes. If the agent cannot run the probe locally, ask the user for its redacted output; never request the discovery file itself.

## Task commands (send only in original WeCom conversation)

| Command | Meaning |
|---|---|
| /dirs | Conversation location, scoped output and delivery limits (no paths in groups) |
| /tasks | Recent tasks |
| /detail 12 or /progress 12 | Detail or observed tool steps; not percentage |
| /cancel 12 | Cancel a waiting task |
| /stop 12 | Stops the Bridge waiting/reply path; not proof Orca terminated |
| /resume 12 | Recover explicitly unsubmitted task |
| /retry 12 | Retry only an explicitly rejected task |
| /resend 12 | Deliver the existing result, not a new Agent execution |
| /add 12 text | Queue a follow-up task, not modification of the active task |

Unknown outcomes after restart require checking the original Orca request before any replay. /steer is not supported for live direct execution. Prefer resend for a completed result that was not delivered.

## Files

For missing or blocked artifacts, use [directory configuration](directories.md): identify the actual host and running policy, prefer the scoped output directory, and have the Agent copy only this turn's artifact if a tool writes elsewhere. Verify the delivered file exists. Return its actual absolute path on a separate line outside a code fence:

    FILE: <absolute-path>

Don't assume an empty approved directory list authorizes all locations. Local defaults are session-scoped; empty remote scope denies remote output. Never broaden the privilege to make a failed upload succeed. Use the panel to diagnose path, size or file-policy failures; newly saved file policy requires a graceful restart.

No raw token, DB, logs, config, account ID or session details should be returned with a troubleshooting report. Avoid a general admin API client that exposes all accounts or writes settings. The bridge and existing host authorization remain the source of truth.

## Troubleshoot in order

| Symptom | Check / action |
|---|---|
| Plugin absent or pending | Check actual local host, manifest and native approval. Don't keep reinstalling. |
| Bridge process exists but management unreachable | Check discovery config path/PID, intended loopback port and logs locally. Don't start another. |
| Disabled account | Confirm expected account and user intent before enabling; no rebind unless requested. |
| Reconnecting or kicked | Verify WeCom network and other clients using same Bot ID. Coordinate stop/replacement before reconnect. |
| No target available | Verify Orca host/installed Agents and exact Bot or terminal, refresh only the selected route with user consent. |
| Task pending approval | Ask user to complete native approval; arrival order is managed by Bridge. |
| Unknown execution | Inspect the original Orca turn via official CLI or panel, not DB; no duplicate retry. |
| Executed but no reply | Check delivery status; resend the existing result rather than running it again. |
| File path blocked | Inspect current scoped permission and output path; do not expand approvals or expose secrets. |

## Upgrade or rollback

Determine running version and build SHA (not just displayed version), check no active/approval/queued work, and back up the old executable, protected config and consistent DB without exporting data. Use the release scripts with the exact config or the panel's supported lifecycle. Verify candidate before stopping current service. Graceful shutdown only; no force kill, overwrite live binary or automatic restart after ambiguous failure. Only restore old binary/data when authorized and verified compatible. Confirm the new PID, build SHA, health, WeCom connectivity and one requested private E2E. Report rollback/restore separately.
