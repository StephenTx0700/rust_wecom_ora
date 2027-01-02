# Configure routing, accounts and policies

Prefer the existing Orca panel. Identify the exact configuration and own authorized account first; don't use a default account in multi-account setups without verification.

## Choose route and Agent

1. Confirm Orca is running on intended host. Use the actual CLI help and `orca agent installed --environment local --json` for detected Agents, `orca bot list --environment local --json` for reachable Bots, or `orca terminal list --environment local --json` for active terminals. Filter to relevant identifiers; don't disclose unrelated workspace paths, chats or Bot descriptions. If an old CLI lacks a flag, use its supported equivalent without silently changing host.
2. In Accounts & Routing select the correct WeCom account. Inspect current route; a target might already exist under a renamed Bot. The target is an Orca address, not an Agent provider/model.
3. Pick:
   - Direct: existing local Bot Home Chat for private chat and real per-request progress. Recommended common case.
   - Mail: existing remote Bot/coordination or configured group workflow. Use it when direct mode isn't supported on that target, not to duplicate an accepted request.
   - Terminal: existing Orca pane term_* that actually runs a supported Agent. Do not send to an arbitrary shell or use an ID from another host.
4. If creating a Bot is requested, Accounts & Routing → New Orca Bot with a name and optional existing Bot to initiate creation. Orca presents a creation card. Confirm it exists after user approval; creation itself does not set the route. Choose the desired receiving Agent/model in Orca, using actual installed options. Then bind the chosen account to the exact Bot and verify the route.
5. Test with a unique harmless private WeCom marker. Confirm user received exactly one matching answer, rather than inferring success from an online icon.

## Account binding

- New account: account ID, optional name and target; scan the WeCom QR code and explicitly confirm, then create. Never use manually entered raw bot credentials.
- Rebind: choose the exact account, confirm scope, scan, and apply. Cancellation preserves old credentials. Never rebind a different account or create a duplicate.
- Disable: targeted scope and confirmation; preserves account and history. Never use disable to unbind/remove an unrelated account.
- Group: default mention-only, per-user isolation. Shared-room mode intentionally shares context and control; do not change it without explicit scope. To enable cross-Bot group collaboration choose existing forwarder Bot and the unique authorized target group; confirm configuration and add the Bot to the group. Do not confuse a WeCom group chat with the Orca group.

## Agent settings and permissions

- Full, confirm, read_only are Bridge execution policies; confirm queues approval at ingress and preserves input order, read_only is a prompt restriction, not an OS sandbox. The external Agent and native Orca approvals remain distinct.
- Use Rules and Agent & Trigger for prompt, follow-up and safety settings. Directory settings and file access are in Workspace & files; follow [directory configuration](directories.md) for local/SSH discovery and scoped mutations. Empty local list is session-scoped; empty remote list denies remote outputs.
- File policy changes become effective after a safe Bridge restart. Other supported settings may hot-reload; use the panel to verify current vs saved. Review active tasks before restarting.
- Panel owns the generated SOUL mode block. Do not edit it manually or inject a second forwarding flow. If asked to verify actual task-side response format, see [message contract](message-contract.md).

## Operational boundaries

GET /api/status and /api/targets perform Bot UUID reconciliation and may save renamed Bot routes; use the panel when this behavior is intended. Use /api/metrics only for strictly read-only automated health. The admin API covers all accounts; do not bypass the UI with broad settings POST or credentials unless the user has authorized the specific action and the version's official contract is verified. Prefer the panel for QR and group changes.
