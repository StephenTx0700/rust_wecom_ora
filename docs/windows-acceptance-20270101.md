# Windows acceptance · 2027-01-01

## Real environment and isolated testing

- Real WeCom private chat through Orca, graceful restart, forced bridge exit and targeted network disconnect: one correct reply per test.
- File input and output delivery, recovery and reversed approval order verified.
- Agent tool progress, task-specific stop and normal follow-up verified. Stop does not prove Agent termination.
- QR-only binding, scoped file permissions and native status bar: automated and isolated integration verification.

The development checkpoint passed 328 regular Rust tests plus one read-only database-copy check, seven Node smoke tests, Windows deployment and rollback tests, and isolated bridge recovery/multi-scope/upgrade tests. The extracted local GNU Windows candidate and standalone plugin archive were verified. See [Build and deploy](../BUILD.en.md) for reproducible commands.

## Remaining acceptance

Native release builds and installation, 24-hour stability, actual multi-account and group interaction, and plugin-store delivery remain separate gates. No sustained production-load proof is claimed.
