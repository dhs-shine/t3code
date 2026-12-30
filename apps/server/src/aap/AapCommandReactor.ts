import {
  CommandId,
  GitRefName,
  MessageId,
  ProjectId,
  ThreadId,
} from "@t3tools/contracts/baseSchemas";
import { ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import * as Effect from "effect/Effect";
import { ThreadLaunchService } from "../orchestration-v2/ThreadLaunchService.ts";
import { ThreadManagementService } from "../orchestration-v2/ThreadManagementService.ts";
import { forkParked } from "../serverActivation.ts";
import { commandConfig, connect, type Command, type Outcome } from "./AapCommandRelay.ts";

const runtime = {
  supervised: "approval-required",
  auto_accept_edits: "auto-accept-edits",
  auto: "auto",
  full_access: "full-access",
} as const;

export function executor(
  launches: ThreadLaunchService["Service"],
  threads: ThreadManagementService["Service"],
) {
  return async (c: Command): Promise<Outcome> => {
    const commandId = CommandId.make("aap-command:" + c.command_id);
    const messageId = MessageId.make(commandId);
    const projectId = ProjectId.make(c.t3_project_id);
    const threadId = ThreadId.make(c.external_session_id ?? "aap-thread:" + c.command_id);
    const runtimeMode = runtime[c.runtime_mode];
    const modelSelection = {
      instanceId: ProviderInstanceId.make(c.model_selection.provider_instance_id),
      model: c.model_selection.model,
    };
    const actor = { createdBy: "user", creationSource: "server" } as const;
    if (c.kind === "launch") {
      const result = await Effect.runPromise(
        launches.launch({
          commandId,
          threadId,
          projectId,
          title: c.title ?? "AAP",
          modelSelection,
          runtimeMode,
          interactionMode: "default",
          workspaceStrategy:
            c.workspace_strategy === "root"
              ? { type: "root" }
              : { type: "worktree", baseRef: GitRefName.make("HEAD") },
          initialMessage: { messageId, text: c.prompt ?? "", attachments: [] },
          ...actor,
        }),
      );
      return { thread: result.projection.thread.id };
    }
    const target = await Effect.runPromise(threads.getThreadRecords(threadId, [])).catch(
      () => null,
    );
    if (
      !target ||
      target.thread.archivedAt !== null ||
      target.thread.deletedAt !== null ||
      target.thread.linkOrigin !== undefined ||
      target.thread.lineage.parentThreadId !== null
    )
      return { reason: "thread_not_found" };
    const { thread } = target;
    if (thread.projectId !== projectId) return { reason: "project_not_allowed" };
    if (thread.runtimeMode !== runtimeMode) return { reason: "runtime_mode_denied" };
    if ((thread.worktreePath !== null) !== (c.workspace_strategy === "worktree"))
      return { reason: "worktree_denied" };
    if (
      thread.providerInstanceId !== modelSelection.instanceId ||
      thread.modelSelection.model !== modelSelection.model
    )
      return { reason: "provider_unavailable" };
    if (Date.parse(c.expires_at) <= Date.now()) return { reason: "expired" };
    if (c.kind === "interrupt") {
      const result = await Effect.runPromise(
        threads.interruptThread({ threadId, projectId, commandId }),
      );
      if (result.type !== "interrupt_requested") return { reason: "thread_not_found" };
    } else {
      await Effect.runPromise(
        threads.sendToThread({
          threadId,
          projectId,
          commandId,
          messageId,
          text: c.prompt ?? "",
          attachments: [],
          mode: c.send_mode ?? "auto",
          ...actor,
        }),
      );
    }
    return { thread: threadId };
  };
}

export const start = Effect.gen(function* () {
  const config = commandConfig();
  if (!config) return;
  const execute = executor(yield* ThreadLaunchService, yield* ThreadManagementService);
  yield* forkParked(
    Effect.scoped(
      Effect.gen(function* () {
        yield* Effect.acquireRelease(
          Effect.try(() =>
            connect(config, execute, (msg) => {
              void Effect.runPromise(Effect.logWarning(msg));
            }),
          ),
          (stop) => Effect.sync(stop),
        );
        return yield* Effect.never;
      }),
    ).pipe(Effect.catchCause(() => Effect.logWarning("AAP command relay stopped"))),
  );
});
