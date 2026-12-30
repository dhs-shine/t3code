import * as NodeAssert from "node:assert/strict";
import * as NodeTest from "node:test";
import { liveDeltas, startLive } from "./AapLiveDeltas.ts";
import { loadAapSyncConfigFromEnv, deterministicUuidV5 } from "./AapSyncCore.ts";

const receipt = {
  session_id: "850788e6-1935-499b-a67a-10df3583a6e1",
  effective_sync_mode: "full_encrypted",
};
const message = {
  id: "m",
  threadId: "thread",
  runId: "r",
  role: "assistant",
  text: "hi ",
  streaming: true,
};
function capture() {
  const output: string[] = [];
  const live = liveDeltas(
    {
      send(frame) {
        output.push(frame);
        return true;
      },
      stop() {},
    },
    ["custom phrase"],
  );
  const write = (text: string, streaming = true) => {
    live.update({ ...message, text, streaming });
    live.flush();
  };
  return { live, output, write };
}
void NodeTest.test(
  "only acknowledged active runs can send, revoked and late callbacks cannot reopen them",
  () => {
    const { live, output, write } = capture();
    write("ignored ");
    live.grant("thread", "r", receipt);
    live.update({ ...message, role: "user" });
    live.update({ ...message, runId: "stale" });
    live.update({ ...message, threadId: "other" });
    live.update({ ...message, streaming: false });
    live.flush();
    live.update(message);
    live.grant("thread", "r", { ...receipt, effective_sync_mode: "metadata_only" });
    live.flush();
    write("hidden ");
    live.grant("thread", "r", receipt);
    live.update(message);
    live.grant("thread", null);
    live.flush();
    live.stop();
    live.grant("thread", "r", receipt);
    write("late ");
    NodeAssert.deepEqual(output, []);
  },
);
void NodeTest.test(
  "coalesces text, masks split secrets before slicing and never resends old text",
  () => {
    const { live, output, write } = capture();
    live.grant("thread", "r", receipt);
    live.update(message);
    write("start hello world sk-123456789");
    write("start hello world sk-12345678901234567890 custom ");
    const final = "start hello world sk-12345678901234567890 custom phrase 끝";
    write(final, false);
    write(final, false);
    write("edited", false);
    const parts = output.map((x) => JSON.parse(x));
    NodeAssert.ok(parts.length > 1);
    for (const frame of parts) {
      NodeAssert.equal(frame.event, "assistant_delta");
      NodeAssert.equal(frame.session_id, receipt.session_id);
      NodeAssert.equal(frame.client_turn_id, deterministicUuidV5("t3code:run:r"));
    }
    NodeAssert.equal(
      parts.map((f) => f.delta).join(""),
      "start hello world [REDACTED] [REDACTED] 끝",
    );
    live.stop();
  },
);
void NodeTest.test("UTF-8 frame sizes are bounded and backpressure drops unsent data", () => {
  const frames: string[] = [];
  let online = false;
  const live = liveDeltas(
    {
      send(frame) {
        if (online) frames.push(JSON.parse(frame).delta);
        return online;
      },
      stop() {},
    },
    [],
  );
  live.grant("thread", "r", receipt);
  live.update({ ...message, text: "lost " });
  live.flush();
  online = true;
  const suffix = "한글".repeat(1200);
  live.update({ ...message, text: "lost " + suffix, streaming: false });
  live.flush();
  NodeAssert.equal(frames.join(""), suffix);
  NodeAssert.ok(frames.every((s) => Buffer.byteLength(s) <= 2048));
  live.update({ ...message, text: "x".repeat(65537) });
  live.flush();
  NodeAssert.equal(frames.join(""), suffix);
  live.stop();
});
void NodeTest.test("live mode defaults off and metadata-only sync never opens a relay", () => {
  const cfg = loadAapSyncConfigFromEnv({
    AAP_SYNC_ENABLED: "true",
    AAP_SYNC_TOKEN: "test-only",
    AAP_SYNC_API_URL: "http://localhost",
    AAP_SYNC_ORG_ID: "org",
    AAP_SYNC_PROJECT_ID: "project",
    AAP_SYNC_DEVICE_ID: "device",
    AAP_SYNC_SPKI_HEADER: "a".repeat(64),
  })!;
  NodeAssert.equal(
    startLive(cfg, () => {}, false),
    undefined,
  );
  NodeAssert.equal(
    startLive({ ...cfg, syncMode: "metadata_only" }, () => {}, true),
    undefined,
  );
});
