import * as NodeAssert from "node:assert/strict";
import * as NodeTest from "node:test";
import * as Effect from "effect/Effect";
import { approvalQueue, approvalResponder } from "./AapApprovals.ts";
import { commandConfig } from "./AapCommandRelay.ts";
import type { AapSyncThreadSnapshot } from "./AapSyncCore.ts";
import { liveDeltas } from "./AapLiveDeltas.ts";

const config = commandConfig({
  AAP_SYNC_ENABLED: "true",
  AAP_SYNC_ACCEPT_COMMANDS: "true",
  AAP_SYNC_API_URL: "http://localhost",
  AAP_SYNC_ORG_ID: "org",
  AAP_SYNC_PROJECT_ID: "project",
  AAP_SYNC_DEVICE_ID: "device",
  AAP_SYNC_TOKEN: "test-session-value",
  AAP_SYNC_SPKI_HEADER: "f".repeat(64),
  AAP_SYNC_ALLOWED_PROJECT_IDS: "project",
  AAP_SYNC_ALLOWED_MODELS: "codex:example",
})!;
const session = "11111111-2222-4333-8444-555555555555";
const startedAt = "2026-01-01T00:00:00.000Z";
const time = Date.parse(startedAt);
const item = {
  type: "approval_request",
  requestKind: "command",
  requestId: "request",
  runId: "run",
  prompt: "Run checks?",
  status: "waiting",
  startedAt,
};
function snapshot(fields: Record<string, unknown> = {}): AapSyncThreadSnapshot {
  return {
    threadId: "thread",
    approvalProject: "project",
    title: "demo",
    provider: "codex",
    model: "example",
    runtimeMode: "approval-required",
    branch: null,
    isWorktree: false,
    parentThreadId: null,
    delegationId: null,
    deleted: false,
    runs: [
      {
        id: "run",
        provider: "codex",
        model: "example",
        ordinal: 1,
        status: "waiting",
        requestedAt: startedAt,
        completedAt: null,
      },
    ],
    messages: [
      {
        id: "aap-command:11111111-2222-4333-8444-555555555555",
        runId: "run",
        role: "user",
        text: "Test",
        createdAt: startedAt,
      },
    ],
    items: [
      {
        id: "i",
        runId: "run",
        ordinal: 1,
        type: "approval_request",
        updatedAt: startedAt,
        payloadJson: JSON.stringify({ ...item, ...fields }),
      },
    ],
  };
}
function fixture() {
  const decisions: string[] = [];
  let now = time;
  const thread = {
    projectId: "project",
    runtimeMode: "approval-required",
    deletedAt: null,
    archivedAt: null,
    worktreePath: null,
    providerInstanceId: "codex",
    modelSelection: { model: "example" },
    lineage: { parentThreadId: null },
  };
  const context = {
    request: { kind: "command", status: "pending", responseCapability: { type: "live" } },
    node: { runId: "run" },
    item: { ...item },
  };
  const engine = {
    dispatch: ({ decision }: { decision: string }) =>
      Effect.sync(() => {
        decisions.push(decision);
      }),
  };
  const store = {
    getThreadRecords: () => Effect.succeed({ thread }),
    getRuntimeResponseContext: () => Effect.succeed(context),
  };
  const apply = approvalResponder(
    engine as unknown as Parameters<typeof approvalResponder>[0],
    store as unknown as Parameters<typeof approvalResponder>[1],
    [],
  );
  const queue = approvalQueue(config, apply, () => now);
  const frames: Array<{ approval_id: string; delta: string }> = [];
  const live = liveDeltas(
    {
      send(raw) {
        frames.push(JSON.parse(raw));
        return true;
      },
      stop() {},
    },
    [],
    queue,
  );
  const sync = (s = snapshot(), mode = "full_encrypted") =>
    live.grant("thread", "run", { session_id: session, effective_sync_mode: mode }, s);
  const answer = (decision = "allow", sid = session) =>
    queue.receive(
      JSON.stringify({
        event: "approval_decision",
        approval_id: frames[0]?.approval_id,
        session_id: sid,
        decision,
      }),
    );
  return {
    sync,
    live,
    frames,
    answer,
    decisions,
    context,
    thread,
    expire() {
      now += 61000;
    },
  };
}
void NodeTest.test(
  "approval only offers the visible supervised web request and accepts a single scoped choice",
  async () => {
    for (const decision of ["allow", "deny"]) {
      const f = fixture();
      f.sync();
      f.sync();
      NodeAssert.equal(f.frames.length, 1);
      NodeAssert.equal(f.frames[0]?.delta, "Run checks?");
      await f.answer("allow", "other");
      await f.answer("acceptAlways");
      NodeAssert.deepEqual(f.decisions, []);
      await Promise.all([f.answer(decision), f.answer(decision)]);
      await f.answer(decision);
      NodeAssert.deepEqual(f.decisions, [decision === "allow" ? "accept" : "decline"]);
    }
  },
);
void NodeTest.test("unsafe, unrelated, old and non-interactive requests stay local", () => {
  const f = fixture();
  for (const patch of [
    { prompt: "Bearer abcdefghijklmnop" },
    { prompt: "test-session-value" },
    { prompt: "x".repeat(2000) },
    { prompt: "" },
    { requestKind: "permission" },
    { parentItemId: "nested" },
    { options: [{ decision: "acceptAlways" }] },
    { startedAt: "1970-01-01T00:00:00.000Z" },
    { status: "resolved" },
  ])
    f.sync(snapshot(patch));
  for (const patch of [
    { messages: [] },
    { messages: [...snapshot().messages, { ...snapshot().messages[0]!, id: "local" }] },
    { parentThreadId: "p" },
    { isWorktree: true },
    { approvalProject: "other" },
    { runtimeMode: "full-access" },
    { model: "other" },
  ])
    f.sync({ ...snapshot(), ...patch });
  f.sync(snapshot(), "transcript_only");
  NodeAssert.equal(f.frames.length, 0);
});
void NodeTest.test(
  "local resolution, changed text, expired IDs, policy changes and disconnect invalidate approval",
  async () => {
    for (const mutate of [
      (f: ReturnType<typeof fixture>) => f.expire(),
      (f: ReturnType<typeof fixture>) => f.live.stop(),
      (f: ReturnType<typeof fixture>) => f.sync(snapshot(), "metadata_only"),
      (f: ReturnType<typeof fixture>) => {
        f.context.item.prompt = "different";
      },
      (f: ReturnType<typeof fixture>) => {
        f.context.request.status = "resolved";
      },
      (f: ReturnType<typeof fixture>) => {
        f.thread.runtimeMode = "auto";
      },
      (f: ReturnType<typeof fixture>) => {
        f.context.node.runId = "other";
      },
    ]) {
      const f = fixture();
      f.sync();
      mutate(f);
      await f.answer();
      NodeAssert.deepEqual(f.decisions, []);
    }
  },
);
