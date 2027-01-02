# Agent Skill guide

[中文](agent-skills.md)

The Skill enables an external Agent to install, configure, inspect and maintain WeComOrca. No change or extra Skill installation is required for receiving Orca Bots.

## 1. Install

**First-time installation (recommended): download only the complete platform archive.** Choose your OS at the matching [GitHub Release](https://github.com/StephenTx0700/wecom_orca/releases), verify its SHA256 and extract it. It contains the native Bridge, an installable Orca plugin folder, scripts, the Skill folder and an importable Skill ZIP.

Give the extracted full directory to the external Agent. From the full bundle root install the Skill with Python 3.10+ (python3 where appropriate):

```sh
python skills/wecom-orca/scripts/install.py --agent codex --user
python skills/wecom-orca/scripts/install.py --agent cursor --project /path/to/existing-workspace
python skills/wecom-orca/scripts/install.py --agent grok-build --user
```

For GUI upload select the included `wecom-orca-bridge-skill.zip` at the bundle root, or import the `skills/wecom-orca/` directory when supported. Open that same extracted bundle as workspace or give its path to the Agent; it uses the bundled plugin and Bridge without another download.

If the Bridge is already installed, users can fetch only the separate Skill ZIP, verify and extract it, then run `python scripts/install.py --agent codex --user` from the extracted `wecom-orca` directory. Component ZIPs are optional conveniences.

Choose one Agent and scope. `--user` installs user-wide; `--project` selects an existing workspace. Other selectors: `claude`, `gemini`, `opencode`, `codebuddy`, `trae`, `qoder`, `qoder-cn`, `universal`, and `hermes` (existing profile, user scope only; set HERMES_HOME for a custom profile). You can also import the whole Skill directory via your client's appropriate UI.

Eligible ChatGPT workspaces can upload the standalone ZIP through Plugins → Skills → Add → Upload. A cloud-only Agent cannot access the user's local Orca instance without an authorized local execution environment.

## 2. Invoke

Reload the Agent and confirm `wecom-orca` is available in its skill selector. Use `$wecom-orca` in Codex, `/wecom-orca` where slash invocation is supported, or describe the task directly:

- Install WeComOrca and guide me through WeCom account binding.
- Route this account to an existing Orca Bot.
- Investigate why the Bridge is offline or a task wasn't delivered.
- Discover an account's Orca workspace and configure local or SSH artifact and delivery directories.
- Diagnose an image generated in a tool's default folder and stage its safe return.
- Verify my version and prepare a safe upgrade.

The Agent checks the relevant host, existing installation and target account. QR scanning, approvals and potentially disruptive changes still follow native confirmation. Verify end-to-end with a harmless marker sent in the user's private WeCom chat; it should receive exactly one matching response.

## 3. Workspace and file delivery

Identify the actual execution host and account's running route before opening Workspace & files. Treat the Orca workspace, local Direct artifact root, context folder and account/SSH-host delivery permission separately. Discovery does not prove Agent filesystem access; stage settings, save explicitly and safely restart after file-policy changes. Use native absolute paths on Windows, macOS and Linux, and remote POSIX paths for SSH. Empty local scope means conversation-only; empty remote scope denies delivery.

If a tool generates this turn's output elsewhere, have the Agent copy it into the authorized delivery directory when permitted, preserve the original and return the exact `FILE:` path. Never broaden permissions or replay a task just to deliver an existing result. See the [user guide](usage.en.md).

## 4. Troubleshoot

The optional local helpers verify a release archive against its checksum file and inspect read-only aggregate Bridge health:

```sh
python scripts/verify_release.py --asset /path/to/archive.zip --checksums /path/to/SHA256SUMS.txt
python scripts/probe.py --admin-file /path/to/data/admin.json --config /path/to/config.toml
```

Substitute actual paths. The installer does not overwrite differing Skills; back up the existing Skill, explicitly replace the full directory with the chosen version, and reload and verify the loaded copy. Updating a ZIP alone does not update an installed Skill.  the probe never prints the admin token or modifies the Bridge. Account connectivity alone is not proof of real delivery. See the [user guide](usage.en.md) for account, routing and task operations.

References: [Agent Skills](https://agentskills.io/specification), [ChatGPT Skills](https://help.openai.com/en/articles/20001066-skills-in-chatgpt), [Orca Skills](https://github.com/stablyai/orca/blob/main/docs/site/content/docs/cli/skills.mdx).
