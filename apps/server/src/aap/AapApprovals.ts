import { CommandId, RuntimeRequestId, ThreadId } from "@t3tools/contracts/baseSchemas";
import * as Effect from "effect/Effect";
import { DispatchModeLimit } from "../orchestration-v2/DispatchModeLimit.ts";
import type { OrchestratorV2 } from "../orchestration-v2/Orchestrator.ts";
import type { ProjectionStoreV2 } from "../orchestration-v2/ProjectionStore.ts";
import type { commandConfig } from "./AapCommandRelay.ts";
import { redactSensitiveText, type AapSyncThreadSnapshot } from "./AapSyncCore.ts";

type Config = NonNullable<ReturnType<typeof commandConfig>>;
type Offer = {
  thread: string;
  session: string;
  run: string;
  request: string;
  kind: string;
  summary: string;
  project: string;
  provider: string;
  model: string;
};
type Pending = Offer & { id: string; expires: number };
type Apply = (offer: Pending, allow: boolean, current: () => boolean) => Promise<void>;

function summary(item: Record<string, unknown>, secrets: readonly string[]) {
  if (
    item.type !== "approval_request" ||
    item.status !== "waiting" ||
    !["command", "file-read", "file-change"].includes(String(item.requestKind)) ||
    item.parentItemId != null ||
    item.pushHooks ||
    item.fullAccessOverride ||
    item.appName ||
    typeof item.prompt !== "string" ||
    !item.prompt.trim()
  )
    return;
  const options = item.options;
  if (
    options !== undefined &&
    (!Array.isArray(options) ||
      !["accept", "decline"].every((decision) =>
        options.some(
          (o: Record<string, unknown>) => o?.decision === decision && !o.scope && !o.warning,
        ),
      ))
  )
    return;
  const text = [item.prompt, item.reason].filter(Boolean).join("\n");
  if (
    Buffer.byteLength(text) > 1800 ||
    /[\u0000-\u0008\u000b-\u001f\u007f\u202a-\u202e\u2066-\u2069]/u.test(text) ||
    redactSensitiveText(text, secrets).redacted
  )
    return;
  return text;
}

export function approvalQueue(config: Config, apply: Apply, now = Date.now) {
  const inFlight = new Set<string>();
  const pending = new Map<string, Pending>();
  const issued = new Map<string, number>();
  function clear(thread?: string) {
    for (const [id, offer] of pending) if (!thread || offer.thread === thread) pending.delete(id);
  }
  return {
    clear,
    sync(
      thread: string,
      session: string,
      run: string,
      snapshot: AapSyncThreadSnapshot,
      send: (raw: string) => boolean,
    ) {
      const project = snapshot.approvalProject;
      const active = snapshot.runs.find((r) => r.id === run);
      const inputs = snapshot.messages.filter((m) => m.runId === run && m.role === "user");
      if (
        !project ||
        !config.projects.includes(project) ||
        snapshot.threadId !== thread ||
        snapshot.deleted ||
        snapshot.parentThreadId !== null ||
        snapshot.isWorktree ||
        snapshot.runtimeMode !== "approval-required" ||
        !config.providers.get(snapshot.provider)?.includes(snapshot.model) ||
        active?.provider !== snapshot.provider ||
        active.model !== snapshot.model ||
        inputs.length === 0 ||
        !inputs.every((m) => /^aap-command:[a-f0-9]{8}-(?:[a-f0-9]{4}-){3}[a-f0-9]{12}$/.test(m.id))
      ) {
        clear(thread);
        return;
      }
      const time = now();
      for (const [key, until] of issued) if (until <= time) issued.delete(key);
      const valid = new Map<string, Offer>();
      for (const entry of snapshot.items) {
        if (
          entry.runId !== run ||
          entry.type !== "approval_request" ||
          entry.payloadJson.length > 16384
        )
          continue;
        let item: Record<string, unknown>;
        try {
          item = JSON.parse(entry.payloadJson);
        } catch {
          continue;
        }
        if (
          !item ||
          item.runId !== run ||
          typeof item.requestId !== "string" ||
          !item.requestId ||
          item.requestId.length > 512
        )
          continue;
        const start = Date.parse(String(item.startedAt));
        if (!Number.isFinite(start) || start > time + 5000 || time - start >= 60000) continue;
        const text = summary(item, config.sync.redactSecretValues ?? []);
        if (!text) continue;
        const offer: Offer = {
          thread,
          session,
          run,
          request: item.requestId,
          kind: String(item.requestKind),
          summary: text,
          project,
          provider: snapshot.provider,
          model: snapshot.model,
        };
        const key = JSON.stringify([thread, run, offer.request]);
        valid.set(offer.request, offer);
        if (issued.has(key) || issued.size >= 512 || pending.size >= 32) continue;
        const id = crypto.randomUUID();
        const expires = Math.min(time + 60000, start + 60000);
        if (
          send(
            JSON.stringify({
              event: "approval_requested",
              session_id: session,
              approval_id: id,
              tool_name: offer.kind,
              delta: text,
              timeout_secs: Math.ceil((expires - time) / 1000),
            }),
          )
        ) {
          issued.set(key, time + 120000);
          pending.set(id, { ...offer, id, expires });
        }
      }
      for (const [key, offer] of pending) {
        const next = valid.get(offer.request);
        if (
          offer.expires <= time ||
          (offer.thread === thread &&
            (!next ||
              next.run !== offer.run ||
              next.session !== offer.session ||
              next.summary !== offer.summary ||
              next.kind !== offer.kind ||
              next.project !== offer.project ||
              next.provider !== offer.provider ||
              next.model !== offer.model))
        )
          pending.delete(key);
      }
    },
    async receive(raw: string) {
      if (Buffer.byteLength(raw) > 1024) return;
      let frame: Record<string, unknown>;
      try {
        frame = JSON.parse(raw);
      } catch {
        return;
      }
      if (
        frame?.event !== "approval_decision" ||
        typeof frame.approval_id !== "string" ||
        (frame.decision !== "allow" && frame.decision !== "deny")
      )
        return;
      const offer = pending.get(frame.approval_id);
      if (!offer || offer.session !== frame.session_id || offer.expires <= now()) return;
      const current = () => pending.get(offer.id) === offer && offer.expires > now();
      if (inFlight.has(offer.id)) return;
      inFlight.add(offer.id);
      try {
        await apply(offer, frame.decision === "allow", current);
      } finally {
        inFlight.delete(offer.id);
        pending.delete(offer.id);
      }
    },
  };
}

export function approvalResponder(
  engine: OrchestratorV2["Service"],
  store: ProjectionStoreV2["Service"],
  secrets: readonly string[],
): Apply {
  return (offer, allow, current) =>
    Effect.runPromise(
      Effect.gen(function* () {
        const threadId = ThreadId.make(offer.thread);
        const requestId = RuntimeRequestId.make(offer.request);
        const { thread } = yield* store.getThreadRecords(threadId, []);
        if (
          thread.deletedAt !== null ||
          thread.archivedAt !== null ||
          thread.linkOrigin !== undefined ||
          thread.lineage.parentThreadId !== null ||
          thread.worktreePath !== null ||
          thread.projectId !== offer.project ||
          thread.runtimeMode !== "approval-required" ||
          thread.providerInstanceId !== offer.provider ||
          thread.modelSelection.model !== offer.model
        )
          return;
        const { request, node, item } = yield* store.getRuntimeResponseContext(threadId, requestId);
        if (
          request?.status !== "pending" ||
          request.responseCapability.type !== "live" ||
          request.kind !== offer.kind ||
          node?.runId !== offer.run ||
          item?.type !== "approval_request" ||
          item.runId !== offer.run ||
          item.requestId !== requestId ||
          item.requestKind !== offer.kind ||
          summary(item, secrets) !== offer.summary ||
          !current()
        )
          return;
        yield* engine
          .dispatch({
            type: "runtime-request.respond",
            commandId: CommandId.make("aap-approval:" + offer.id),
            threadId,
            requestId,
            decision: allow ? "accept" : "decline",
            createdBy: "user",
            creationSource: "server",
          })
          .pipe(
            Effect.provideService(DispatchModeLimit, {
              runtimeMode: "approval-required",
              interactionMode: "default",
            }),
          );
      }),
    );
}
