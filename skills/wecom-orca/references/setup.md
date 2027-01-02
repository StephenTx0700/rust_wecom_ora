# Install and configure

1. Run `orca --version` on the actual local host and confirm it is at least 1.4.248; consult `orca plugin list --help` and list plugins if available. Check for a running Bridge first.
2. If the user provides a full release archive or extracted folder, reuse it first. A correct platform bundle contains the native Bridge executable, orca-plugin/orca-plugin.json, scripts/start.ps1 or start.sh, config.example.toml, skills/wecom-orca/ and wecom-orca-bridge-skill.zip. Open the supplied folder, verify platform/version and all required files; skill installed elsewhere does not retain its original bundle location, so use the path the user supplies. Verify an archive against SHA256SUMS.txt from the same trusted release before extraction. For an already extracted bundle, check provenance and version and do not claim the archive checksum was verified unless it was. If no usable files are supplied, obtain the matching full release (v1.0.1 or a later explicitly chosen compatible version) from [WeComOrca releases](https://github.com/StephenTx0700/wecom_orca/releases). If not published, stop rather than silently choosing an older version. The optional scripts/verify_release.py verifies an exact archive against its checksum; it neither downloads nor extracts.
3. For a full bundle, use the bundled orca-plugin/ directory directly; there is no need to download a separate plugin ZIP. For a standalone Skill without a full bundle, use an already installed compatible plugin or obtain the standalone plugin ZIP from the same release when needed. Run `orca plugin validate <plugin-directory> --json` and show the trust/capability requirements. With user permission run `orca plugin install <plugin-directory>`; the user reviews its approval in Orca. Do not reuse an approval fingerprint for different bytes.
4. Prefer running the verified native Bridge already included in the platform bundle; use its startup script with the intended configuration. Open the Enterprise WeChat Bridge panel to recognize the running instance. Only use the panel download option if no suitable verified Bridge is available. Never start a duplicate instance or silently replace an existing installation.

| Host | Initial startup (from platform package) |
|---|---|
| Windows | `powershell -ExecutionPolicy Bypass -File scripts\start.ps1` |
| macOS/Linux | `bash scripts/start.sh` |

If using the panel, open via the plugin ID reported from `orca plugin list` and the panel named wecom-bridge. Review approval state before proceeding. For exact CLI flags use `orca plugin open --help`.

The bridge binary's `--version --json` is inert; use it on a verified artifact, not a random executable. For explicit setup, use the same installed binary:

    wecom-orca-bridge setup --config <absolute-config-path>

On Windows use the executable's full path with .exe. First-run setup and new/rebound accounts need QR confirmation by the user. A cancellation does not replace existing credentials. Existing externally configured callback mode is separate.

5. In the panel choose the account and its Orca target (see [routing and configuration](routing.md)):
   - Direct: local Bot Home Chat, e.g. bot:my-wecom-bot.
   - Mail: remote targets and group collaboration.
   - Terminal: an existing Orca terminal pane.
   Creating a new Orca Bot is a separate user-approved operation. It does not automatically change an account route. Group collaboration needs an existing forwarder Bot added to the intended Orca group.
6. Validate the connection with the local probe documented in [operation and recovery](operation.md). The user can then send a harmless unique text marker from their private WeCom conversation and confirm exactly one matching reply. Never infer that success from the bridge's process state.

Use Accounts & routing to select the target and Workspace & files to discover the current local or SSH workspace, inspect a directory, stage a recommendation, and review/save file policy. Do not treat Bridge/SSH checks as Agent permissions; never auto-authorize the whole disk or a remote root. WeCom `/dirs` reports the current conversation, not administrator-wide paths. Do not write credentials or alter running configurations by guessing. For startup or upgrade outside the panel, use the shipped scripts with the exact selected config and allow existing work to drain. Default is one instance; backup and rollback before replacing it.


### Verify release provenance (optional signed mode)

Checksum verification alone reports checksum_only; it does not authenticate
the publisher. If an independently trusted Ed25519 public key is available,
pass --manifest RELEASE_PROVENANCE.json --signature RELEASE_PROVENANCE.sig
--public-key <trusted-public.pem> --tag <expected release tag> in addition to
--asset and --checksums to verify_release.py (requires Node.js 22). A valid
signature reports signature_verified. Do not get the trust root from the
downloaded package or manifest. Unsigned releases are never reported verified.
