# Agent compatibility and host selection

The same portable Agent Skill is installed once per external Agent or workspace. It does not grant shell/native UI access, install a WeCom connector, or need to be present on every receiving Orca Bot. Use the actual runtime's tool approval process. Install in the host where the external Agent runs, not the machine that merely displays its web UI.

## Local installation

From the extracted Skill folder use the installer with explicit scope:

| Agent | --agent | Project / user skill root | Invocation |
|---|---|---|---|
| OpenAI Codex / local ChatGPT coding environment | codex | .agents/skills / ~/.agents/skills | $wecom-orca or skill selector |
| Cursor | cursor | .cursor/skills / ~/.cursor/skills | /wecom-orca or skill selector |
| Grok Build | grok-build | .cursor/skills / ~/.cursor/skills | /wecom-orca or Skill selection |
| Claude Code | claude | .claude/skills / ~/.claude/skills | /wecom-orca |
| Gemini CLI | gemini | .gemini/skills / ~/.gemini/skills | /skills list, activate consent |
| OpenCode | opencode | .agents/skills / ~/.agents/skills (documented compatibility path) | skill tool / selector |
| CodeBuddy / WorkBuddy Code | codebuddy | .codebuddy/skills / ~/.codebuddy/skills | /wecom-orca |
| TRAE CLI | trae | .trae/skills / ~/.trae/skills | /skills or requested skill; desktop import may differ |
| Qoder CLI (including China) | qoder / qoder-cn | .qoder/skills / ~/.qoder/skills | /wecom-orca; /skills reload |
| Shared Agent Skills directory | universal | .agents/skills / ~/.agents/skills | host-specific selector |
| Hermes Agent | hermes | user profile only: HERMES_HOME/skills or ~/.hermes/skills | host skill selector |

Examples:

    python scripts/install.py --agent codex --project <existing-workspace>
    python scripts/install.py --agent grok-build --user
    python scripts/install.py --agent hermes --user

Hermes requires an existing selected profile directory; if it uses a custom profile, set HERMES_HOME to the actual path on that runtime. Do not create a new Hermes profile just to install this Skill.

TRAE desktop or TraeWork may use a different user skill location; use its Skills settings to import the whole directory or the supported project location.

The installer copies real directories (not symlinks), avoids rewriting a different installed copy, and makes no Orca/config changes. To update a different installed Skill, back it up and explicitly replace the complete Skill folder after confirmation; reload the client and verify the actual loaded reference (e.g. directories.md when supported). A new ZIP alone does not upgrade an installed Skill. Reopen the Agent session and verify it sees the Skill by name through its own selector. If it doesn't, use the client's supported manual import or exact scope; don't create duplicate copies in many directories. Orca's Skills UI can show discovered local skills; Orca's built-in `orca skills install` is for Orca's own bundled skills, not this custom one. With user approval and the repository actually published, a compatible local Agent may use `npx skills add <repository> --skill wecom-orca` instead.

## ChatGPT and cloud agents

Where the ChatGPT Skills upload feature is available, upload the single-folder Skill ZIP. Official docs currently limit it to eligible workspace products/settings. Plus alone does not establish access. Codex's local skill support is separate.

A hosted model can read instructions but can't probe a user's PC without an authorized local executor. If there is local terminal only, run CLI and scripts; if UI is also available, guide the QR and trusted plugin approvals through native surfaces. If neither is available, provide host commands and request only redacted results, never credentials, full discovery files or a publicly exposed Bridge admin port. A future remote MCP integration requires a separate least-privilege authenticated design; this Skill provides no MCP server.

## Pick the actual Orca Agent

Orca's selected Agent is different from the external Agent running this Skill. External Codex can configure a receiving Hermes Bot, for example. Verify the real target host and supported provider via `orca agent installed --environment local --json` (check installed CLI help first; remote workspaces require their actual selector). Do not infer support from brand names. The user selects the Agent/model inside Orca and the Bridge binds to the resulting Bot or terminal, not to an arbitrary ChatGPT web chat address.

Sources: [Agent Skills standard](https://agentskills.io/specification), [Codex skills](https://learn.chatgpt.com/docs/build-skills), [Grok Build skills](https://docs.grok.com/build/agents-window/skills), [Claude Code skills](https://code.claude.com/docs/en/skills), [Gemini CLI skills](https://geminicli.com/docs/cli/skills/), [OpenCode skills](https://opencode.ai/docs/skills/), [Hermes skill authoring](https://hermes-agent.nousresearch.com/docs/user-guide/skills/bundled/software-development/software-development-hermes-agent-skill-authoring), [Orca skills](https://github.com/stablyai/orca/blob/main/docs/site/content/docs/cli/skills.mdx), [CodeBuddy skills](https://www.codebuddy.cn/docs/cli/skills), [TRAE CLI skills](https://docs.trae.cn/cli_skill), [Qoder CLI skills](https://docs.qoder.com/cli/Skills).
