# Opt-in OTLP thread correlation

T3 history uses the thread ID as external_session_id. AAP's OTLP receiver
only recognizes session.id, gen_ai.conversation.id or langfuse.session.id.
The Orchestrator dispatch spans and EventSink.writeIfRunCurrent already
identify a single thread. EventSink.write can contain multiple threads and
only labels the first one, so it is not a safe source.

When T3CODE_AAP_OTLP_SESSIONS=true and AAP_SYNC_DEVICE_ID is a nonzero UUID,
set session.id only on the named, single-thread spans at export. Use the
existing T3 namespace UUIDv5 helper with t3code:session:<lowercase device UUID>:<thread>.
This is a correlation label, never an access grant. AAP scopes this label
again by organization and project. Use no prompts, credentials or raw device
IDs in the added attribute. Do not infer identity across other spans, replace
existing labels, or add to an already full attribute list. Do not add spans,
DB queries or model calls. Leave the local trace and disabled path unchanged.

Test disabled, malformed, ambiguous, existing-label and cross-device cases.
Use both HTTP encodings and verify the same expected scoped session in the
AAP outbox. This does not claim that every span in a trace belongs to the
thread or that an observation authorizes reading a T3 conversation.
