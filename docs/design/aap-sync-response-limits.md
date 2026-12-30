# Bounded AAP history receipts

2026-12-31 · feat/aap-command-relay at 0de2aeb0. In apps/server/src/aap/AapSyncCore.ts, pushAapSyncBatch retains all response chunks, only handles request errors, and accepts malformed HTTP 200 bodies as success. A slow, oversized or aborted reply can consume memory or stall the serial scheduler. A live or approval grant should never outlast a failed refresh.

Use the Python collector's 256 KiB success cap, counted as bytes even without Content-Length. Only HTTP 200 requires a body. Terminate other responses immediately and preserve the status for tombstones, authorization failure and backoff. Reject malformed receipts, partial bodies and invalid sequence numbers using fixed diagnostics, with an absolute 30 second deadline including connection and body. Keep redirects disabled. Invalidate live state on receipt failure. Do not change the AAP API, connection pool or retry delays.

Test normal receipts at the byte limit, oversize chunks, malformed or interrupted bodies, redirects and immediate terminal responses through a loopback server. Retain existing retry and state-file tests. Rolling back restores the previous client behavior without data migration.
