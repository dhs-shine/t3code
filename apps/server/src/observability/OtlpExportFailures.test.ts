import { assert, it } from "@effect/vitest";
import * as ConfigProvider from "effect/ConfigProvider";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as Serialization from "effect/observability/OtlpSerialization";
import * as Failures from "./OtlpExportFailures.ts";

const serializer = (env: Record<string, string>) =>
  Failures.layer("metrics").pipe(
    Layer.provide(Serialization.layerJson),
    Layer.provide(FetchHttpClient.layer),
    Layer.provide(ConfigProvider.layer(ConfigProvider.fromEnv({ env }))),
  );

it.effect("keeps metric partial rejection counts without exposing collector messages", () =>
  Effect.gen(function* () {
    const codec = yield* Serialization.OtlpSerialization;
    const reply = new TextEncoder().encode(
      '{"partialSuccess":{"rejectedDataPoints":"2","errorMessage":"private body"}}',
    );
    const ack = codec.partialSuccess?.(reply);
    assert.strictEqual(ack?.rejected, 2);
    assert.notInclude(ack?.message ?? "", "private body");
  }).pipe(Effect.provide(serializer({}))),
);

it.effect("projects only opted-in metric resources and leaves the shared input intact", () =>
  Effect.gen(function* () {
    const attributes = ["host.name", "service.instance.id", "service.name"].map((key) => ({
      key,
      value: { stringValue: "fixture" },
    }));
    const resource = { attributes, droppedAttributesCount: 0 };
    for (const enabled of [false, true]) {
      const codec = yield* Effect.provide(
        Effect.service(Serialization.OtlpSerialization),
        serializer(enabled ? { T3CODE_AAP_OTLP_METRICS: "true" } : {}),
      );
      const body = codec.metrics({ resourceMetrics: [{ resource, scopeMetrics: [] }] });
      assert.isTrue(body._tag === "Uint8Array");
      if (body._tag !== "Uint8Array") return;
      const text = new TextDecoder().decode(body.body);
      assert.strictEqual(text.includes("host.name"), !enabled);
      assert.include(text, "service.instance.id");
      assert.include(text, "service.name");
      assert.lengthOf(resource.attributes, 3);
    }
  }),
);
