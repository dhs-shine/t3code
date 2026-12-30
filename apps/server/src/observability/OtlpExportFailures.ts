import type { OtlpSignal } from "@t3tools/contracts/server";
import * as Config from "effect/Config";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Metric from "effect/Metric";
import * as HttpClient from "effect/http/HttpClient";
import type * as HttpBody from "effect/http/HttpBody";
import type * as OtlpMetrics from "effect/observability/OtlpMetrics";
import type * as OtlpTracer from "effect/observability/OtlpTracer";
import * as OtlpSerialization from "effect/observability/OtlpSerialization";

import * as AapTraceSession from "./AapTraceSession.ts";
import { otlpExportAttemptFailuresTotal } from "./Metrics.ts";

const aapResourceKeys = new Set([
  "service.name",
  "service.version",
  "service.instance.id",
  "service.namespace",
  "deployment.environment",
  "deployment.environment.name",
  "telemetry.sdk.name",
  "telemetry.sdk.version",
  "telemetry.sdk.language",
]);

function projectAapResource(data: OtlpMetrics.MetricsData): OtlpMetrics.MetricsData {
  return {
    ...data,
    resourceMetrics: data.resourceMetrics.map((group) => ({
      ...group,
      resource: {
        ...group.resource,
        attributes: group.resource.attributes.filter(({ key }) => aapResourceKeys.has(key)),
      },
    })),
  };
}

/**
 * Re-provides the HttpClient and OtlpSerialization one OTLP exporter uses, counting its failed
 * attempts on the metrics channel. The exporter applies `filterStatusOk` and its retries outside
 * this client, so a non-2xx arrives here as a response and each retry is counted.
 */
export const layer = (signal: OtlpSignal) =>
  Layer.effectContext(
    Effect.gen(function* () {
      const context = yield* Effect.context<never>();
      const client = yield* HttpClient.HttpClient;
      const serialization = yield* OtlpSerialization.OtlpSerialization;
      const projectResource =
        signal === "metrics" &&
        (yield* Config.Boolean("T3CODE_AAP_OTLP_METRICS").pipe(
          Config.orElse(() => Config.succeed(false)),
        ));
      const device = signal === "traces" ? yield* AapTraceSession.deviceForSessions : undefined;
      const decode = serialization.partialSuccess;
      const failures = (reason: string) =>
        Metric.withAttributes(otlpExportAttemptFailuresTotal, { signal, reason });
      // Encoding runs synchronously inside the exporter, before any request exists.
      const counted =
        <A>(encode: (data: A) => HttpBody.HttpBody) =>
        (data: A) => {
          try {
            return encode(data);
          } catch (error) {
            failures("encode").updateUnsafe(1, context);
            throw error;
          }
        };
      return Context.make(
        HttpClient.HttpClient,
        client.pipe(
          HttpClient.tap((response) =>
            response.status >= 200 && response.status < 300
              ? Effect.void
              : Metric.update(failures(`status_${response.status}`), 1),
          ),
          HttpClient.tapError(() => Metric.update(failures("transport"), 1)),
        ),
      ).pipe(
        Context.add(OtlpSerialization.OtlpSerialization, {
          traces: counted((data: OtlpTracer.TraceData) =>
            serialization.traces(device ? AapTraceSession.withSessions(data, device) : data),
          ),
          metrics: counted((data: OtlpMetrics.MetricsData) =>
            serialization.metrics(projectResource ? projectAapResource(data) : data),
          ),
          ...(decode
            ? {
                partialSuccess: (body: Uint8Array) => {
                  const ack = decode(body);
                  return {
                    rejected: ack.rejected,
                    message: ack.message ? "Collector reported a warning" : "",
                  };
                },
              }
            : {}),
          logs: counted(serialization.logs),
        }),
      );
    }),
  );
