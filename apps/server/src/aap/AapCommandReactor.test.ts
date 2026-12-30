import * as NodeTest from "node:test";
import * as NodeAssert from "node:assert/strict";
import * as Effect from "effect/Effect";
import { executor } from "./AapCommandReactor.ts";
import type { Command } from "./AapCommandRelay.ts";
import type { ThreadLaunchService } from "../orchestration-v2/ThreadLaunchService.ts";
import type { ThreadManagementService } from "../orchestration-v2/ThreadManagementService.ts";

function makeCommand(overrides: Partial<Command> = {}): Command {
  return {
    event: "command",
    command_id: "11111111-2222-4333-8444-555555555555",
    kind: "send",
    t3_project_id: "proj-1",
    external_session_id: "thread-1",
    title: null,
    prompt: "Run checks",
    runtime_mode: "supervised",
    workspace_strategy: "root",
    send_mode: null,
    model_selection: { provider_instance_id: "codex", model: "gpt-5" },
    redacted: false,
    expires_at: new Date(Date.now() + 50_000).toISOString(),
    ...overrides,
  };
}

function makeThread(overrides: Record<string, unknown> = {}) {
  return {
    id: "thread-1",
    projectId: "proj-1",
    runtimeMode: "approval-required",
    worktreePath: null,
    providerInstanceId: "codex",
    modelSelection: { instanceId: "codex", model: "gpt-5" },
    archivedAt: null,
    deletedAt: null,
    linkOrigin: undefined,
    lineage: { parentThreadId: null },
    ...overrides,
  };
}

function makeServices(
  thread: ReturnType<typeof makeThread> | null,
  interruptType: "interrupt_requested" | "no_active_run" = "interrupt_requested",
) {
  const launches: unknown[] = [];
  const sends: unknown[] = [];
  const interrupts: unknown[] = [];
  const launchService = {
    launch: (input: unknown) => {
      launches.push(input);
      const id = (input as { threadId: string }).threadId;
      return Effect.succeed({ projection: { thread: { id } } });
    },
  } as unknown as ThreadLaunchService["Service"];
  const threadService = {
    getThreadRecords: () =>
      thread ? Effect.succeed({ thread }) : Effect.fail(new Error("missing")),
    sendToThread: (input: unknown) => {
      sends.push(input);
      return Effect.succeed({ type: "sent" });
    },
    interruptThread: (input: unknown) => {
      interrupts.push(input);
      return Effect.succeed({ type: interruptType });
    },
  } as unknown as ThreadManagementService["Service"];
  return { launches, sends, interrupts, run: executor(launchService, threadService) };
}

void NodeTest.test(
  "executor launches root and worktree threads with deterministic IDs and runtime mapping",
  async () => {
    const { launches, run } = makeServices(null);
    const rootResult = await run(
      makeCommand({
        kind: "launch",
        external_session_id: null,
        title: "Fix bug",
        runtime_mode: "auto_accept_edits",
      }),
    );
    NodeAssert.deepEqual(rootResult, {
      thread: "aap-thread:11111111-2222-4333-8444-555555555555",
    });
    const worktreeResult = await run(
      makeCommand({
        command_id: "22222222-2222-4333-8444-555555555555",
        kind: "launch",
        external_session_id: null,
        runtime_mode: "full_access",
        workspace_strategy: "worktree",
      }),
    );
    NodeAssert.deepEqual(worktreeResult, {
      thread: "aap-thread:22222222-2222-4333-8444-555555555555",
    });
    const first = launches[0] as Record<string, unknown>;
    NodeAssert.equal(first.commandId, "aap-command:11111111-2222-4333-8444-555555555555");
    NodeAssert.equal(first.runtimeMode, "auto-accept-edits");
    NodeAssert.deepEqual(first.workspaceStrategy, { type: "root" });
    NodeAssert.equal(first.createdBy, "user");
    NodeAssert.equal(first.creationSource, "server");
    const second = launches[1] as Record<string, unknown>;
    NodeAssert.equal(second.runtimeMode, "full-access");
    NodeAssert.deepEqual(second.workspaceStrategy, { type: "worktree", baseRef: "HEAD" });
  },
);

void NodeTest.test("executor dispatches send and interrupt when local guards match", async () => {
  const { sends, interrupts, run } = makeServices(makeThread());
  NodeAssert.deepEqual(await run(makeCommand({ send_mode: "steer" })), { thread: "thread-1" });
  const sent = sends[0] as Record<string, unknown>;
  NodeAssert.equal(sent.commandId, "aap-command:11111111-2222-4333-8444-555555555555");
  NodeAssert.equal(sent.messageId, sent.commandId);
  NodeAssert.equal(sent.mode, "steer");
  NodeAssert.equal(sent.createdBy, "user");
  NodeAssert.equal(sent.creationSource, "server");

  NodeAssert.deepEqual(await run(makeCommand({ kind: "interrupt", prompt: null })), {
    thread: "thread-1",
  });
  NodeAssert.equal(interrupts.length, 1);

  const inactive = makeServices(makeThread(), "no_active_run");
  NodeAssert.deepEqual(await inactive.run(makeCommand({ kind: "interrupt", prompt: null })), {
    reason: "thread_not_found",
  });
});

void NodeTest.test(
  "executor enforces thread state, project, mode, workspace, provider and deadline guards",
  async () => {
    const cases: ReadonlyArray<[ReturnType<typeof makeThread> | null, Partial<Command>, string]> = [
      [null, {}, "thread_not_found"],
      [makeThread({ archivedAt: "2026-12-30T00:00:00Z" }), {}, "thread_not_found"],
      [makeThread({ deletedAt: "2026-12-30T00:00:00Z" }), {}, "thread_not_found"],
      [makeThread({ linkOrigin: { environmentId: "env-1" } }), {}, "thread_not_found"],
      [makeThread({ lineage: { parentThreadId: "parent-1" } }), {}, "thread_not_found"],
      [makeThread({ projectId: "other" }), {}, "project_not_allowed"],
      [makeThread({ runtimeMode: "full-access" }), {}, "runtime_mode_denied"],
      [
        makeThread({ worktreePath: "/repo/.wt" }),
        { workspace_strategy: "root" },
        "worktree_denied",
      ],
      [makeThread({ worktreePath: null }), { workspace_strategy: "worktree" }, "worktree_denied"],
      [makeThread({ providerInstanceId: "claude_code" }), {}, "provider_unavailable"],
      [
        makeThread({ modelSelection: { instanceId: "codex", model: "other" } }),
        {},
        "provider_unavailable",
      ],
      [makeThread(), { expires_at: new Date(Date.now() - 1_000).toISOString() }, "expired"],
    ];
    for (const [thread, patch, expected] of cases) {
      const { sends, interrupts, run } = makeServices(thread);
      NodeAssert.deepEqual(await run(makeCommand(patch)), { reason: expected }, expected);
      NodeAssert.equal(sends.length, 0);
      NodeAssert.equal(interrupts.length, 0);
    }
  },
);

void NodeTest.test("launch preserves the configured built-in provider instance", async () => {
  for (const id of ["claudeAgent", "antigravity"]) {
    const { launches, run } = makeServices(null);
    await run(
      makeCommand({
        kind: "launch",
        external_session_id: null,
        model_selection: { provider_instance_id: id, model: "model" },
      }),
    );
    NodeAssert.deepEqual((launches[0] as { modelSelection: unknown }).modelSelection, {
      instanceId: id,
      model: "model",
    });
  }
});
