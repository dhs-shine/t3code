import * as Config from "effect/Config";
import * as Effect from "effect/Effect";
import type * as OtlpTracer from "effect/observability/OtlpTracer";
import { deterministicUuidV5 } from "../aap/AapSyncCore.ts";

const singleThread = new Set([
  "orchestrationV2.dispatch.threadCreate",
  "orchestrationV2.dispatch.once",
  "orchestrationV2.dispatch.withReceipt",
  "orchestrationV2.EventSink.writeIfRunCurrent",
]);
const labels = new Set(["session.id", "gen_ai.conversation.id", "langfuse.session.id"]);

export const deviceForSessions = Effect.gen(function* () {
  const enabled = yield* Config.Boolean("T3CODE_AAP_OTLP_SESSIONS").pipe(
    Config.orElse(() => Config.succeed(false)),
  );
  if (!enabled) return undefined;
  const id = (yield* Config.String("AAP_SYNC_DEVICE_ID").pipe(
    Config.orElse(() => Config.succeed("")),
  ))
    .trim()
    .toLowerCase();
  return /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/u.test(id) &&
    id !== "00000000-0000-0000-0000-000000000000"
    ? id
    : undefined;
});

function correlate(span: OtlpTracer.OtlpSpan, device: string): OtlpTracer.OtlpSpan {
  if (!singleThread.has(span.name) || span.attributes.length >= 128 || span.droppedAttributesCount)
    return span;
  let thread: string | undefined;
  for (const { key, value } of span.attributes) {
    if (labels.has(key)) return span;
    if (key !== "orchestration_v2.thread_id") continue;
    if (thread !== undefined || !value.stringValue) return span;
    thread = value.stringValue;
  }
  if (!thread || !/^[a-zA-Z0-9_.:-]{1,200}$/u.test(thread)) return span;
  const stringValue = deterministicUuidV5(`t3code:session:${device}:${thread}`);
  return {
    ...span,
    attributes: [...span.attributes, { key: "session.id", value: { stringValue } }],
  };
}

export function withSessions(data: OtlpTracer.TraceData, device: string): OtlpTracer.TraceData {
  return {
    ...data,
    resourceSpans: data.resourceSpans.map((resource) => ({
      ...resource,
      scopeSpans: resource.scopeSpans.map((scope) => ({
        ...scope,
        spans: scope.spans.map((span) => correlate(span, device)),
      })),
    })),
  };
}
