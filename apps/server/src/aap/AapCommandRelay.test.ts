import test from "node:test";
import assert from "node:assert/strict";
import { createServer } from "node:http";
import { once } from "node:events";
import { commandConfig, connect, receiver, terminalStatus } from "./AapCommandRelay.ts";
const env = {
  AAP_SYNC_ENABLED: "true",
  AAP_SYNC_ACCEPT_COMMANDS: "true",
  AAP_SYNC_API_URL: "http://127.0.0.1:38991",
  AAP_SYNC_ORG_ID: "org",
  AAP_SYNC_PROJECT_ID: "project",
  AAP_SYNC_TOKEN: "test-only",
  AAP_SYNC_DEVICE_ID: "device",
  AAP_SYNC_SPKI_HEADER: "a".repeat(64),
  AAP_SYNC_ALLOWED_PROJECT_IDS: "local",
  AAP_SYNC_ALLOWED_MODELS: "codex:gpt-5",
};
const config = commandConfig(env)!;
const frame = {
  event: "command",
  kind: "send",
  command_id: "10000000-0000-4000-8000-000000000000",
  external_session_id: "test",
  title: null,
  prompt: "Hello",
  redacted: false,
  t3_project_id: "local",
  model_selection: { provider_instance_id: "codex", model: "gpt-5" },
  send_mode: null,
  workspace_strategy: "root",
  runtime_mode: "supervised",
  expires_at: new Date(Date.now() + 55000).toISOString(),
};
test("command intake requires explicit sync, commands, projects, models and a bound device", () => {
  for (const key of Object.keys(env)) assert.equal(commandConfig({ ...env, [key]: "" }), null, key);
  assert.equal(commandConfig({ ...env, AAP_SYNC_API_URL: "https://example.org" }), null);
  assert.deepEqual([401, 403, 404, 500].map(terminalStatus), [true, true, true, false]);
});
test("rejects escalation, malformed frames and replay before local execution", async () => {
  let calls = 0;
  const receive = receiver(config, async () => {
    calls++;
    return { thread: "test" };
  });
  for (const [patch, reason] of [
    [{ runtime_mode: "full_access" }, "runtime_mode_denied"],
    [{ workspace_strategy: "worktree" }, "worktree_denied"],
    [{ t3_project_id: "other" }, "project_not_allowed"],
    [{ expires_at: new Date(0).toISOString() }, "expired"],
    [
      { model_selection: { provider_instance_id: "codex", model: "other" } },
      "provider_unavailable",
    ],
  ] as const) {
    const r = await receive(JSON.stringify({ ...frame, ...patch }));
    assert.ok(r && "reason_code" in r && r.reason_code === reason);
  }
  for (const patch of [
    { prompt: "가".repeat(1400) },
    { cwd: "/tmp" },
    { event: "remote_prompt" },
    { prompt: "" },
    { external_session_id: null },
  ])
    assert.equal(await receive(JSON.stringify({ ...frame, ...patch })), null);
  assert.equal(calls, 0);
  assert.equal((await receive(JSON.stringify(frame)))?.status, "accepted");
  assert.equal((await receive(JSON.stringify(frame)))?.status, "rejected");
  assert.equal(calls, 1);
});
test("unauthorized upgrade halts reconnection", async () => {
  let count = 0;
  const server = createServer();
  server.on("upgrade", (_, socket) => {
    count++;
    socket.end("HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n");
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const address = server.address();
  assert.ok(address && typeof address !== "string");
  const warnings: string[] = [];
  const stop = connect(
    commandConfig({ ...env, AAP_SYNC_API_URL: "http://127.0.0.1:" + address.port })!,
    async () => ({ thread: "unused" }),
    (m) => warnings.push(m),
  );
  try {
    await new Promise((resolve) => setTimeout(resolve, 1400));
    assert.equal(count, 1);
    assert.ok(warnings.includes("AAP command relay authorization denied"));
  } finally {
    stop();
    server.close();
  }
});
