# AAP outbound command relay

Starting from clean feat/aap-server-sync 6c831e81. AapHistorySyncReactor only exports history. No existing consumer handles AAP commands. The protocol owner is api-foundation docs/design/aap-to-local-t3-command-relay.md §10.

Add a separately enabled, bounded outbound device socket at server startup. Reuse the existing AAP sync credentials, validate the allowed projects, providers, thread state, workspace, deadline and runtime ceiling locally before ThreadManagementService dispatch. Use deterministic command IDs and refuse duplicates. Never forward paths or credentials as capabilities. Stop on authentication failures. Closing the scope or disabling AAP_SYNC_ACCEPT_COMMANDS stops command intake without affecting history sync. No schema migration or client changes.

In progress. Exercise inactive settings, invalid frames, mismatched targets, replay and disconnect using isolated node tests. Check server types and lint. Do not run against live T3 data.
