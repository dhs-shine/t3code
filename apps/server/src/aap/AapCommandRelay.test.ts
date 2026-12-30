import * as NodeTest from "node:test";
import * as NodeAssert from "node:assert/strict";
import * as NodeHttp from "node:http";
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
void NodeTest.test(
  "command intake requires explicit sync, commands, projects, models and a bound device",
  () => {
    for (const key of Object.keys(env))
      NodeAssert.equal(commandConfig({ ...env, [key]: "" }), null, key);
    NodeAssert.equal(commandConfig({ ...env, AAP_SYNC_API_URL: "https://example.org" }), null);
    NodeAssert.deepEqual([401, 403, 404, 500].map(terminalStatus), [true, true, true, false]);
  },
);
void NodeTest.test(
  "rejects escalation, malformed frames and replay before local execution",
  async () => {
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
      NodeAssert.ok(r && "reason_code" in r && r.reason_code === reason);
    }
    for (const patch of [
      { prompt: "가".repeat(1400) },
      { cwd: "/tmp" },
      { event: "remote_prompt" },
      { prompt: "" },
      { external_session_id: null },
    ])
      NodeAssert.equal(await receive(JSON.stringify({ ...frame, ...patch })), null);
    NodeAssert.equal(calls, 0);
    NodeAssert.equal((await receive(JSON.stringify(frame)))?.status, "accepted");
    NodeAssert.equal((await receive(JSON.stringify(frame)))?.status, "rejected");
    NodeAssert.equal(calls, 1);
  },
);
void NodeTest.test(
  "tolerates minor positive clock skew and handles launch/interrupt frames",
  async () => {
    const seen: string[] = [];
    const receive = receiver(config, async (c) => {
      seen.push(c.kind);
      return { thread: c.external_session_id ?? "aap-thread:" + c.command_id };
    });
    const skewOk = {
      ...frame,
      command_id: "20000000-0000-4000-8000-000000000000",
      expires_at: new Date(Date.now() + 63_000).toISOString(),
    };
    NodeAssert.equal((await receive(JSON.stringify(skewOk)))?.status, "accepted");
    for (const offset of [66_000, -1_000]) {
      const r = await receive(
        JSON.stringify({
          ...frame,
          command_id: "30000000-0000-4000-8000-000000000000",
          expires_at: new Date(Date.now() + offset).toISOString(),
        }),
      );
      NodeAssert.ok(r && "reason_code" in r && r.reason_code === "expired");
    }
    const launch = {
      ...frame,
      command_id: "40000000-0000-4000-8000-000000000000",
      kind: "launch",
      external_session_id: null,
      title: "New task",
      send_mode: null,
      expires_at: new Date(Date.now() + 55_000).toISOString(),
    };
    const launchAck = await receive(JSON.stringify(launch));
    NodeAssert.equal(launchAck?.status, "accepted");
    NodeAssert.equal(
      launchAck && "external_session_id" in launchAck ? launchAck.external_session_id : null,
      "aap-thread:40000000-0000-4000-8000-000000000000",
    );
    const interrupt = {
      ...frame,
      command_id: "50000000-0000-4000-8000-000000000000",
      kind: "interrupt",
      prompt: null,
      send_mode: null,
      title: null,
      expires_at: new Date(Date.now() + 55_000).toISOString(),
    };
    NodeAssert.equal((await receive(JSON.stringify(interrupt)))?.status, "accepted");
    NodeAssert.deepEqual(seen, ["send", "launch", "interrupt"]);
  },
);
void NodeTest.test("unauthorized upgrade halts reconnection", async () => {
  let count = 0;
  const server = NodeHttp.createServer();
  server.on("upgrade", (_, socket) => {
    count++;
    socket.end("HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n");
  });
  await new Promise<void>((resolve, reject) => {
    server.once("error", reject);
    server.listen(0, "127.0.0.1", resolve);
  });
  const address = server.address();
  NodeAssert.ok(address && typeof address !== "string");
  const warnings: string[] = [];
  const stop = connect(
    commandConfig({ ...env, AAP_SYNC_API_URL: "http://127.0.0.1:" + address.port })!,
    async () => ({ thread: "unused" }),
    (m) => warnings.push(m),
  );
  try {
    await new Promise((resolve) => setTimeout(resolve, 1400));
    NodeAssert.equal(count, 1);
    NodeAssert.ok(warnings.includes("AAP command relay authorization denied"));
  } finally {
    stop();
    server.close();
  }
});

void NodeTest.test(
  "built-in Claude and Antigravity IDs require exact local provider/model grants",
  async () => {
    for (const id of ["claudeAgent", "antigravity"]) {
      const config = commandConfig({ ...env, AAP_SYNC_ALLOWED_MODELS: id + ":model" })!;
      NodeAssert.equal(JSON.parse(config.caps).providers[0].provider_instance_id, id);
      const receive = receiver(config, async (c) => ({ thread: c.external_session_id! }));
      const send = (provider_instance_id: string, model: string) =>
        receive(JSON.stringify({ ...frame, model_selection: { provider_instance_id, model } }));
      NodeAssert.equal((await send("generic_acp", "model"))?.status, "rejected");
      NodeAssert.equal((await send(id, "other"))?.status, "rejected");
      NodeAssert.equal((await send(id, "model"))?.status, "accepted");
    }
  },
);
