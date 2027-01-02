# Admin API and state

[中文](admin-api.md) · [Build and deploy](../BUILD.en.md)

## Endpoints

Default listener: `127.0.0.1:9488`. All requests require `X-Admin-Token`. The local administrator discovery file (`data/admin.json` or managed installation) contains the token. It grants administrator-wide access, not WeCom user access; never print, share or commit it.

| Method and path | Purpose |
|---|---|
| GET `/api/status?account=ops` | Account, connection, config summary, version and build SHA |
| GET `/api/targets` | Orca Bots, group chats and terminals |
| GET `/api/doctor` | Diagnostics and up to five remote SSH targets |
| GET `/api/metrics` | Process, connection, execution, delivery and upload metrics |
| GET `/api/sessions` | Database-wide session mapping (administrator view) |
| GET `/api/stats` | Aggregate turns, seven-day trend and delivery stats |
| GET `/api/tasks?account=ops&page=1&status=running&id=12` | Account/page/state/ID filters; explicit running task detail may include progress |
| POST `/api/tasks/cancel-waiting` | `{"account":"ops","id":12}`; only capacity waits, conflicts if no longer waiting |
| POST `/api/settings` | Hot-update account routes and rules |
| POST `/api/directories` | Directory discovery, bounded browsing and checks on the current assigned route |
| GET/POST `/api/file-policy` | Running/saved policy; saved values apply after restart |
| POST `/api/accounts` | Add after new QR pairing; no manual Bot ID/Secret |
| POST `/api/accounts/enabled` | `{"account_id":"ops","enabled":false}`; hot enable/disable |
| POST `/api/pair/start` / GET `/api/pair/status` / POST `/api/pair/apply` | Existing-account QR; new QR uses `pair_key=__new__` staging and add |
| POST `/api/orchestration/create-bot` | Request create approval from an existing Orca Bot, no implicit route changes |
| POST `/api/orchestration/setup` | Confirm SOUL and Mail route for group collaboration |
| POST `/api/reload` | Reload supported settings |
| POST `/api/shutdown` | Graceful shutdown request, not a hard stop |

Read-only example (provide the token locally without printing it):

```bash
curl -fsS -H "X-Admin-Token: $ADMIN_TOKEN" http://127.0.0.1:9488/api/metrics
```

Directory center: `{"account_id":"ops","op":"discover"}` returns the running route/host, Orca workspace and recommendation. Subsequent `browse` / `inspect` / `prepare` must include `path`, `expected_target`, `expected_location` and `expected_host` (null for local) matching the returned route. Stale routes are rejected. Only prepare creates the server-selected recommendation; inspect writes/removes a random marker locally and probes remote permission bits without writing. No directory operation grants file delivery permission.

File policy edits use `scope` = `global` (`local_roots`, `remote_roots`), `account` (`account`, `inherit`, `roots`), or `host` (`host`, `inherit`, `roots`). An empty list is not unrestricted access. Saving reports a pending restart.

## Task states

| State | Meaning |
|---|---|
| `approval` / `received` | Awaiting approval / received |
| `waiting` / `queued` | Capacity wait / session queue |
| `running` | Execution in progress |
| `delivered` | First result delivered |
| `delivery_failed` | Result exists but first delivery failed |
| `unknown` | Execution must be verified; no automatic replay |
| `recoverable` | Unsubmitted work eligible for recovery |
| `rejected` | Rejected, retry subject to conditions |
| `stopped` / `cancelled` | Bridge waiting stopped / cancelled; not proof of Agent termination |
| `command` / `ignored` | Control command / ignored message |

Execution and delivery are independent. Recovery/replay does not duplicate assistant history; message IDs are deduplicated per account.

## Metrics and logs

- `turns_*` tracks execution results; `delivery_*` tracks actual delivery attempts including replay.
- `upload_*` covers inbound attachment sync to Orca; `wecom_media_upload_*` covers actual WeCom media uploads.
- `turn_p50_ms` / `turn_p95_ms` use valid latency samples; unknown execution does not fabricate a runtime. Process counters reset on restart; SQLite tasks persist.
- Record version, `git_sha`, PID and actual SHA256. A version string alone is not exact build provenance.
- `turn_id` correlates logs. `--log-file` overrides `[logging].file`; default rotation is 10 MiB × 3. Protect logs, discovery files and backups.

See [architecture](architecture-route-c.md) and the [user guide](usage.en.md).
