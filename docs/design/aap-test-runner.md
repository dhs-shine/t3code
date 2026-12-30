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
