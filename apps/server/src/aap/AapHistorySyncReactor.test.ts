import * as NodeAssert from "node:assert/strict";
import * as NodeFS from "node:fs";
import * as NodeHttp from "node:http";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeTest from "node:test";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import * as AapHistorySyncReactor from "./AapHistorySyncReactor.ts";
import { deterministicUuidV5 } from "./AapSyncCore.ts";

void NodeTest.test(
  "AapHistorySyncReactor is a zero-overhead no-op when AAP_SYNC_ENABLED is unset",
  async () => {
    const prevEnabled = process.env.AAP_SYNC_ENABLED;
    delete process.env.AAP_SYNC_ENABLED;
    let subscribed = false;

    const orchestratorLayer = Layer.succeed(Orchestrator.OrchestratorV2, {
      streamReactorEvents: () => {
        subscribed = true;
        return Stream.empty;
      },
    } as unknown as Orchestrator.OrchestratorV2["Service"]);

    const projectionLayer = Layer.succeed(
      ProjectionStore.ProjectionStoreV2,
      {} as unknown as ProjectionStore.ProjectionStoreV2["Service"],
    );

    try {
      await Effect.runPromise(
        Effect.scoped(
          Effect.gen(function* () {
            const reactor = yield* AapHistorySyncReactor.AapHistorySyncReactor;
            yield* reactor.start();
          }).pipe(
            Effect.provide(
              AapHistorySyncReactor.layer.pipe(
                Layer.provide(Layer.mergeAll(orchestratorLayer, projectionLayer)),
              ),
            ),
          ),
        ),
      );
      NodeAssert.equal(subscribed, false);
    } finally {
      if (prevEnabled !== undefined) process.env.AAP_SYNC_ENABLED = prevEnabled;
    }
  },
);

void NodeTest.test(
  "AapHistorySyncReactor subscribes to reactor events, resolves parent delegationId, redacts secrets, and syncs to AAP",
  async () => {
    const tmp = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t3-aap-reactor-"));
    const stateFile = NodePath.join(tmp, "state.json");
    const received: Array<{
      readonly headers: NodeHttp.IncomingHttpHeaders;
      readonly body: Record<string, unknown>;
    }> = [];

    let resolveReceived!: () => void;
    const receivedPromise = new Promise<void>((resolve) => {
      resolveReceived = resolve;
    });

    const server = NodeHttp.createServer((req, res) => {
      const chunks: Buffer[] = [];
      req.on("data", (c: Buffer) => chunks.push(c));
      req.on("end", () => {
        const body = JSON.parse(Buffer.concat(chunks).toString("utf8")) as Record<string, unknown>;
        received.push({ headers: req.headers, body });
        res.writeHead(200, { "content-type": "application/json" });
        res.end(
          JSON.stringify({
            server_acked_seq: 1,
            items_inserted: 1,
            items_deduplicated: 0,
          }),
        );
        resolveReceived();
      });
    });

    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const addr = server.address();
    NodeAssert.ok(addr && typeof addr === "object");

    const savedEnv: Record<string, string | undefined> = {};
    const setEnv = (k: string, v: string) => {
      savedEnv[k] = process.env[k];
      process.env[k] = v;
    };
    setEnv("AAP_SYNC_ENABLED", "true");
    setEnv("AAP_SYNC_API_URL", `http://127.0.0.1:${addr.port}`);
    setEnv("AAP_SYNC_ORG_ID", "00000000-0000-0000-0000-000000000001");
    setEnv("AAP_SYNC_PROJECT_ID", "00000000-0000-0000-0000-000000000002");
    setEnv("AAP_SYNC_DEVICE_ID", "00000000-0000-0000-0000-000000000003");
    setEnv("AAP_SYNC_TOKEN", "reactor-session-tok");
    setEnv("AAP_SYNC_ORIGIN", "http://localhost:5173");
    setEnv("AAP_SYNC_SPKI_HEADER", "b".repeat(64));
    setEnv("AAP_SYNC_STATE_FILE", stateFile);
    setEnv("AAP_SYNC_DEBOUNCE_MS", "25");

    const now = DateTime.makeUnsafe("2026-12-26T00:00:00.000Z");

    try {
      const scope = await Effect.runPromise(Scope.make());
      const eventQueue = await Effect.runPromise(Queue.unbounded<{ readonly threadId: string }>());

      const orchestratorLayer = Layer.succeed(Orchestrator.OrchestratorV2, {
        streamReactorEvents: (mode: string) => {
          NodeAssert.equal(mode, "withTurnItems");
          return Stream.fromQueue(eventQueue);
        },
      } as unknown as Orchestrator.OrchestratorV2["Service"]);

      const projectionLayer = Layer.succeed(ProjectionStore.ProjectionStoreV2, {
        getThreadRecords: (threadId: string, tables: ReadonlyArray<string>) => {
          if (threadId === "thread-parent" && tables.includes("subagents")) {
            return Effect.succeed({
              subagents: [{ id: "subagent-42", childThreadId: "thread-child" }],
            });
          }
          return Effect.succeed({
            thread: {
              id: "thread-child",
              title: "Child Bearer reactor-secret-1",
              providerInstanceId: "codex",
              modelSelection: { instanceId: "codex", model: "gpt-5" },
              runtimeMode: "auto-accept-edits",
              branch: "feat/child",
              worktreePath: "/tmp/wt",
              lineage: {
                parentThreadId: "thread-parent",
                relationshipToParent: "subagent",
                rootThreadId: "thread-parent",
              },
              deletedAt: null,
            },
            runs: [
              {
                id: "run-1",
                ordinal: 1,
                providerInstanceId: "codex",
                modelSelection: { instanceId: "codex", model: "gpt-5" },
                status: "completed",
                requestedAt: now,
                completedAt: now,
              },
            ],
            messages: [
              {
                id: "msg-1",
                runId: "run-1",
                role: "user",
                text: "Check tpk_0123456789abcdef0123456789abcdef",
                createdAt: now,
              },
              {
                id: "msg-2",
                runId: "run-1",
                role: "assistant",
                text: "Verified",
                createdAt: now,
              },
            ],
            turnItems: [
              {
                id: "item-1",
                runId: "run-1",
                ordinal: 1,
                type: "command_execution",
                updatedAt: now,
                input: "echo ok",
              },
            ],
          });
        },
      } as unknown as ProjectionStore.ProjectionStoreV2["Service"]);

      await Effect.runPromise(
        Effect.gen(function* () {
          const reactor = yield* AapHistorySyncReactor.AapHistorySyncReactor;
          yield* reactor.start();
          yield* Queue.offer(eventQueue, { threadId: "thread-child" });
        }).pipe(
          Effect.provideService(Scope.Scope, scope),
          Effect.provide(
            AapHistorySyncReactor.layer.pipe(
              Layer.provide(Layer.mergeAll(orchestratorLayer, projectionLayer)),
            ),
          ),
        ),
      );

      await Promise.race([
        receivedPromise,
        new Promise<never>((_, reject) =>
          setTimeout(() => reject(new Error("timed out waiting for reactor sync")), 3000),
        ),
      ]);

      await Effect.runPromise(Scope.close(scope, Exit.void));

      NodeAssert.equal(received.length, 1);
      const req = received[0]!;
      NodeAssert.equal(req.headers.origin, "http://localhost:5173");
      NodeAssert.equal(req.headers.cookie, "foundation_session=reactor-session-tok");
      NodeAssert.equal(req.headers["x-client-cert-spki-sha256"], "b".repeat(64));
      NodeAssert.equal(req.body.external_session_id, "thread-child");
      NodeAssert.equal(req.body.parent_external_session_id, "thread-parent");
      NodeAssert.equal(req.body.delegation_id, deterministicUuidV5("t3code:subagent:subagent-42"));
      NodeAssert.equal(req.body.delegated_runtime_mode, "auto_accept_edits");
      NodeAssert.ok(!String(req.body.title).includes("reactor-secret-1"));
      NodeAssert.ok(!JSON.stringify(req.body).includes("tpk_0123456789abcdef"));
    } finally {
      for (const [k, v] of Object.entries(savedEnv)) {
        if (v === undefined) delete process.env[k];
        else process.env[k] = v;
      }
      server.close();
      NodeFS.rmSync(tmp, { recursive: true, force: true });
    }
  },
);
