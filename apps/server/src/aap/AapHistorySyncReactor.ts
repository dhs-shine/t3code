import type { ThreadId } from "@t3tools/contracts/baseSchemas";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import type * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";

import * as Orchestrator from "../orchestration-v2/Orchestrator.ts";
import * as ProjectionStore from "../orchestration-v2/ProjectionStore.ts";
import { approvalQueue, approvalResponder } from "./AapApprovals.ts";
import { commandConfig } from "./AapCommandRelay.ts";
import { startLive } from "./AapLiveDeltas.ts";
import { forkParked } from "../serverActivation.ts";
import {
  AapHistorySyncScheduler,
  deterministicUuidV5,
  loadAapSyncConfigFromEnv,
  type AapSyncThreadSnapshot,
} from "./AapSyncCore.ts";

export class AapHistorySyncReactor extends Context.Service<
  AapHistorySyncReactor,
  {
    readonly start: () => Effect.Effect<void, never, Scope.Scope>;
  }
>()("t3/aap/AapHistorySyncReactor") {}

const isoOf = (value: DateTime.DateTime | null | undefined): string =>
  value ? DateTime.formatIso(value) : new Date().toISOString();

const make = Effect.gen(function* () {
  const engine = yield* Orchestrator.OrchestratorV2;
  const projections = yield* ProjectionStore.ProjectionStoreV2;

  const loadSnapshot = (threadId: string): Effect.Effect<AapSyncThreadSnapshot | null> =>
    projections.getThreadRecords(threadId as ThreadId, ["runs", "messages", "turnItems"]).pipe(
      Effect.flatMap((records) => {
        const { thread, runs, messages, turnItems } = records;
        const parentThreadId = thread.lineage.parentThreadId;
        const lookupDelegationId: Effect.Effect<string | null> =
          parentThreadId === null
            ? Effect.succeed(null)
            : projections.getThreadRecords(parentThreadId, ["subagents"]).pipe(
                Effect.map((parentRecords) => {
                  const match = parentRecords.subagents.find((s) => s.childThreadId === thread.id);
                  return match ? deterministicUuidV5(`t3code:subagent:${match.id}`) : null;
                }),
                Effect.catchCause(() => Effect.succeed(null)),
              );
        return lookupDelegationId.pipe(
          Effect.map(
            (delegationId) =>
              ({
                threadId: thread.id,
                ...(thread.archivedAt === null && thread.linkOrigin === undefined
                  ? { approvalProject: thread.projectId }
                  : {}),
                title: thread.title,
                provider: thread.providerInstanceId,
                model: thread.modelSelection.model,
                runtimeMode: thread.runtimeMode,
                branch: thread.branch,
                isWorktree: thread.worktreePath !== null,
                parentThreadId,
                delegationId,
                deleted: thread.deletedAt !== null,
                runs: runs.map((r) => ({
                  id: r.id,
                  ordinal: r.ordinal,
                  provider: r.providerInstanceId,
                  model: r.modelSelection.model,
                  status: r.status,
                  requestedAt: isoOf(r.requestedAt),
                  completedAt: r.completedAt ? isoOf(r.completedAt) : null,
                })),
                messages: messages.map((m) => ({
                  id: m.id,
                  runId: m.runId,
                  role: m.role,
                  text: m.text,
                  createdAt: isoOf(m.createdAt),
                })),
                items: turnItems.map((it) => ({
                  id: it.id,
                  runId: it.runId,
                  ordinal: it.ordinal,
                  type: it.type,
                  updatedAt: isoOf(it.updatedAt),
                  payloadJson: JSON.stringify(it),
                })),
              }) satisfies AapSyncThreadSnapshot,
          ),
        );
      }),
      Effect.catchCause(() => Effect.succeed(null)),
    );

  const start: AapHistorySyncReactor["Service"]["start"] = Effect.fn("AapHistorySyncReactor.start")(
    function* () {
      const config = loadAapSyncConfigFromEnv();
      if (config === null) {
        return;
      }
      const warn = (msg: string) => {
        void Effect.runPromise(Effect.logWarning(msg));
      };
      const commands =
        process.env.AAP_SYNC_REMOTE_APPROVALS === "true" && config.syncMode === "full_encrypted"
          ? commandConfig()
          : null;
      const approvals = commands
        ? approvalQueue(
            commands,
            approvalResponder(engine, projections, config.redactSecretValues ?? []),
          )
        : undefined;
      const live = startLive(config, warn, undefined, approvals);
      const scheduler = new AapHistorySyncScheduler(
        config,
        (threadId) => Effect.runPromise(loadSnapshot(threadId)),
        warn,
        live,
      );
      yield* Effect.addFinalizer(() =>
        Effect.sync(() => {
          scheduler.dispose();
        }),
      );
      if (live) {
        yield* forkParked(
          Stream.runForEach(engine.streamDomainEvents, (event) =>
            Effect.sync(() => {
              if (event.type === "message.updated") live.update(event.payload);
            }),
          ).pipe(
            Effect.catchCause(() => Effect.logWarning("AAP live event stream stopped")),
            Effect.ensuring(Effect.sync(live.stop)),
          ),
        );
      }
      yield* forkParked(
        Stream.runForEach(engine.streamReactorEvents("withTurnItems"), (event) =>
          Effect.sync(() => {
            scheduler.enqueue(event.threadId);
          }),
        ).pipe(
          Effect.catchCause((cause) =>
            Effect.logWarning("AAP history sync event stream failed", { cause }),
          ),
        ),
      );
    },
  );

  return { start } satisfies AapHistorySyncReactor["Service"];
});

export const layer = Layer.effect(AapHistorySyncReactor, make);
