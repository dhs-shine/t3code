# AAP one-shot approvals

2026-12-31. The AAP contract is docs/design/t3-remote-approvals.md. The current AapRelaySocket live connection refuses all inbound data. Enable approval decisions only with AAP_SYNC_REMOTE_APPROVALS, live deltas and valid command configuration. Use the same authenticated socket and successful history receipts. Keep a bounded list of one-shot random IDs for supervised web runs only. Never forward stored history, hidden prompts or persistent choices.

On answer check session, expiry and one-shot ID. Re-read the request, thread, project, run, instance, model, workspace and visible summary locally. Only a live pending request can become a single accept or decline. Apply DispatchModeLimit during Orchestrator dispatch. Closing, deletion, replay or changed context cannot grant access. Test guards, expiry, decline and scope release with isolated services and the AAP integration harness. Disabling intake and restarting is sufficient to roll back.
