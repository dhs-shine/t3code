import { assert, it } from "@effect/vitest";
import * as ConfigProvider from "effect/ConfigProvider";
import * as Effect from "effect/Effect";
import type * as OtlpTracer from "effect/observability/OtlpTracer";
import { expect, test } from "vite-plus/test";
import * as Session from "./AapTraceSession.ts";

const device = "abcdef12-0000-4000-8000-000000000001";
const thread = { key: "orchestration_v2.thread_id", value: { stringValue: "thread-1" } };
const span: OtlpTracer.OtlpSpan = {
  name: "orchestrationV2.EventSink.writeIfRunCurrent",
  traceId: "1".repeat(32),
  spanId: "2".repeat(16),
  parentSpanId: undefined,
  kind: 1,
  startTimeUnixNano: "1",
  endTimeUnixNano: "2",
  status: { code: 0 },
  attributes: [thread],
  events: [],
  links: [],
  droppedAttributesCount: 0,
  droppedEventsCount: 0,
  droppedLinksCount: 0,
};

function project(input: OtlpTracer.OtlpSpan, deviceId = device) {
  const result = Session.withSessions(
    {
      resourceSpans: [
        {
          resource: { attributes: [], droppedAttributesCount: 0 },
          scopeSpans: [{ scope: { name: "test" }, spans: [input] }],
        },
      ],
    },
    deviceId,
  );
  return result.resourceSpans[0]!.scopeSpans[0]!.spans[0]!;
}

it.effect("requires explicit opt-in and a bound nonzero device UUID", () =>
  Effect.gen(function* () {
    const read = (env: Record<string, string>) =>
      Effect.provide(
        Session.deviceForSessions,
        ConfigProvider.layer(ConfigProvider.fromEnv({ env })),
      );
    const enabled = { T3CODE_AAP_OTLP_SESSIONS: "true" };
    assert.isUndefined(yield* read({ AAP_SYNC_DEVICE_ID: device }));
    assert.isUndefined(yield* read(enabled));
    assert.isUndefined(yield* read({ ...enabled, AAP_SYNC_DEVICE_ID: "invalid" }));
    assert.isUndefined(
      yield* read({ ...enabled, AAP_SYNC_DEVICE_ID: "00000000-0000-0000-0000-000000000000" }),
    );
    assert.strictEqual(
      yield* read({ ...enabled, AAP_SYNC_DEVICE_ID: device.toUpperCase() }),
      device,
    );
  }),
);

test("keeps the same thread label across exports but separates devices and threads", () => {
  const output = project(span);
  expect(output.attributes[1]?.key).toBe("session.id");
  expect(project(span)).toEqual(output);
  expect(project(output)).toBe(output);
  expect(span.attributes).toEqual([thread]);
  expect(project(span, device.slice(0, -1) + "2").attributes[1]).not.toEqual(output.attributes[1]);
  expect(
    project({ ...span, attributes: [{ ...thread, value: { stringValue: "thread-2" } }] })
      .attributes[1],
  ).not.toEqual(output.attributes[1]);
});

test("does not guess the owner of a batch or override explicit sessions", () => {
  for (const input of [
    { ...span, name: "orchestrationV2.EventSink.write" },
    { ...span, attributes: [thread, thread] },
    { ...span, attributes: [{ ...thread, value: { stringValue: "invalid id" } }] },
    {
      ...span,
      attributes: [
        thread,
        ...Array.from({ length: 127 }, (_, i) => ({ ...thread, key: String(i) })),
      ],
    },
    { ...span, droppedAttributesCount: 1 },
    ...["session.id", "gen_ai.conversation.id", "langfuse.session.id"].map((key) => ({
      ...span,
      attributes: [thread, { ...thread, key }],
    })),
  ])
    expect(project(input)).toBe(input);
});
