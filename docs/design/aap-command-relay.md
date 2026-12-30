# AAP outbound command relay

Starting from clean feat/aap-server-sync 6c831e81. AapHistorySyncReactor only exports history. No existing consumer handles AAP commands. The protocol owner is api-foundation docs/design/aap-to-local-t3-command-relay.md §10.

Add a separately enabled, bounded outbound device socket at server startup. Reuse the existing AAP sync credentials, validate the allowed projects, providers, thread state, workspace, deadline and runtime ceiling locally before ThreadManagementService dispatch. Use deterministic command IDs and refuse duplicates. Never forward paths or credentials as capabilities. Stop on authentication failures. Closing the scope or disabling AAP_SYNC_ACCEPT_COMMANDS stops command intake without affecting history sync. No schema migration or client changes.

## Configuration

Enable history sync first. Set `AAP_SYNC_ACCEPT_COMMANDS=true` and supply both comma-separated allowlists. `AAP_SYNC_ALLOWED_PROJECT_IDS` contains local T3 project IDs. `AAP_SYNC_ALLOWED_MODELS` contains configured provider and model pairs such as `codex:gpt-5`. These values are advertised to the device owner and do not probe provider availability. The default `AAP_SYNC_MAX_RUNTIME_MODE` is `supervised`. Worktrees require `AAP_SYNC_ALLOW_WORKTREE=true`. Restart the server after changing settings.

The device uses the sync session and client certificate. Header-based device identity is limited to loopback development. Acknowledgment means local intake succeeded. Provider completion arrives separately through history sync. The receiver accepts one operation at a time and rejects replays within the command lifetime.

## Clock Skew and Shutdown Guard (2026-12-30)

- Allow up to 5 seconds of positive clock skew when checking the 60-second command lifetime ceiling (`expires_at <= now + 65s`) so minor DB-to-laptop drift does not reject freshly issued commands as `expired`, while still blocking far-future expiries and rejecting already-expired commands (`expires_at <= now`).
- Ignore late `command_ack` sends when the relay has been stopped or superseded while an operation was in flight.
- Add direct unit tests for `AapCommandReactor.executor` covering `launch`, `send`, `interrupt`, deterministic IDs, and every local thread/policy guard.

## Built-in provider IDs

The AAP contract in docs/design/t3-provider-policy.md keeps model and instance IDs unchanged. The previous AapCommandRelay.commandConfig rejected T3's built-in claudeAgent and antigravity IDs. Accept these exact IDs in AAP_SYNC_ALLOWED_MODELS, retaining the explicit project, model, thread and runtime checks. AAP separately requires the claude_code or antigravity policy. Test that generic_acp or a different model cannot select Antigravity, and verify the selected ID reaches the launch service. Removing a pair or restarting with intake disabled revokes the local setting.
