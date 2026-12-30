# Run the AAP Node tests under their own runner

The six files in apps/server/src/aap use node:test. In scripts/check-changed.ts,
splitTests currently routes only .github/scripts to Node. Vitest with
--passWithNoTests can report success without enforcing a Node assertion.
The previous changed-file check reported seven Vitest files and no Node step.

Route the AAP directory to the existing Node step. Normalize Windows paths
before matching and keep adjacent server tests in Vitest. Limit the Node
step to one test file at a time when the caller requests one worker.
This preserves direct node --test use and leaves the production server alone.
Future Vitest tests in that directory must be separated or the selector revised.

Test the split with both path styles, duplicates, neighboring directories and
existing CI scripts. Run the real tests and a temporary failing Node assertion
to check the exit status. Verify the affected branch with check:changed.

## Follow-up after restoring the checker

The focused server check reported 82 diagnostics, including Node import
conventions and clock-dependent fixtures. Knip also found private helpers
exported from AapSyncCore and AapCommandRelay. Use the repository's namespace
imports, keep node:test assertions active, remove the HTTP test override,
use a fixed approval clock, and limit helper visibility to their source file.
Preserve runtime deadlines and device policy. Check all six suites and inspect
remaining diagnostics separately. A full server typecheck hit the local memory
guard, so check the three previously reported files in a smaller project.

## Existing server type errors tracked by #635

A single-threaded typecheck of packages/source-control-tanstack-source confirms
three errors. The object literals in visibilityOf (tanStackSourceJson.ts)
and toSummary (TanStackSourcePullRequestProvider.ts) widen checked strings
when spread into the shared change request. Keep the inferred literal unions
with const assertions on those two objects only. Unsupported values must still
omit the property. Run package tsc and both provider and JSON tests. Check
WorkflowStore separately using the server's own compiler configuration.

## WorkflowStore follow-up

The server compiler reproduces TS2769 at stepEnded in WorkflowStore.ts.
Effect.andThen receives either a SQL statement returning rows or Effect.void.
The pause reset has no RETURNING clause and its result is unused. Discard
only that statement's success value with Effect.asVoid. Preserve failure
propagation, the existing transaction, paused-run guard and completed-only
condition. Run the focused typecheck and WorkflowStore tests.
