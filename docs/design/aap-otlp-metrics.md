# AAP OTLP metric interoperability

In a real exporter test the gateway accepted T3 traces and logs but returned
200 with one rejected metric and no stored rows. AAP validates every dimension.
T3 always sends host.name, process.runtime.* and additional resource fields
outside that contract. OtlpExportFailures.layer also rebuilds serialization
without its partialSuccess decoder, hiding the rejection from Effect.

Preserve the native decoder in both encodings. When T3CODE_AAP_OTLP_METRICS
is enabled, project only the metric resource attributes to supported service,
deployment and SDK identity keys after environment attributes are merged.
Keep service.instance.id to distinguish instances. Never drop point labels
or merge different points to bypass the receiver's policy. Extra series with
unsupported labels may still be rejected. The opt-in applies to the configured
metric exporter only. Keep default payloads, destinations and keys unchanged.

Check the real T3 metric gauge in JSON and protobuf against a disposable AAP
API and gateway. Verify rejection with default T3 metadata, admission in opt-in
mode and denial on revocation. Test no mutation of trace/log resources and
preservation of the response decoder. No changes to local T3 user data.
