import * as NodeAssert from "node:assert/strict";
import * as NodeFS from "node:fs";
import * as NodeHttp from "node:http";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeTest from "node:test";

import {
  AapHistorySyncScheduler,
  buildAapSyncBatches,
  deterministicUuidV5,
  loadAapSyncConfigFromEnv,
  pushAapSyncBatch,
  redactSensitiveText,
  type AapSyncConfig,
  type AapSyncThreadSnapshot,
} from "./AapSyncCore.ts";

function sampleSnapshot(
  threadId: string,
  parentThreadId: string | null = null,
): AapSyncThreadSnapshot {
  return {
    threadId,
    title: "Investigate Bearer topsecret999",
    provider: "codex",
    model: "gpt-5",
    runtimeMode: "auto-accept-edits",
    branch: "feat/aap-sync",
    isWorktree: true,
    parentThreadId,
    delegationId: parentThreadId ? deterministicUuidV5("t3code:subagent:sub-1") : null,
    deleted: false,
    runs: [
      {
        id: "run-1",
        ordinal: 1,
        provider: "codex",
        model: "gpt-5",
        status: "completed",
        requestedAt: "2026-12-25T00:00:01Z",
        completedAt: "2026-12-25T00:00:10Z",
      },
    ],
    messages: [
      {
        id: "msg-1",
        runId: "run-1",
        role: "user",
        text: "Check sk-1234567890abcdefghijklmnop in config",
        createdAt: "2026-12-25T00:00:02Z",
      },
      {
        id: "msg-2",
        runId: "run-1",
        role: "assistant",
        text: "Done.",
        createdAt: "2026-12-25T00:00:09Z",
      },
    ],
    items: [
      {
        id: "item-1",
        runId: "run-1",
        ordinal: 1,
        type: "command_execution",
        updatedAt: "2026-12-25T00:00:05Z",
        payloadJson: JSON.stringify({ cmd: "curl -H 'Authorization: Bearer abcdef123456'" }),
      },
    ],
  };
}

void NodeTest.test("deterministic UUIDv5 matches Python tools/aap-t3-sync.py", () => {
  // Cross-checked against uuid.uuid5(NAMESPACE_T3, "t3code:run:run-1")
  NodeAssert.equal(deterministicUuidV5("t3code:run:run-1"), "6ab819d7-3def-59ea-bbd4-d4a15d6bfd2f");
  NodeAssert.notEqual(
    deterministicUuidV5("t3code:run:run-1"),
    deterministicUuidV5("t3code:run:run-2"),
  );
});

void NodeTest.test("redactSensitiveText strips Bearer, API keys, and PEM blocks", () => {
  const input =
    "Authorization: Bearer supersecret\n" +
    "sk-1234567890abcdefghijklmnop\n" +
    "AAP_LOCAL_HOST_TOKEN=hosttok123456\n" +
    "GITHUB_TOKEN=ghtok123456\n" +
    "tpk_0123456789abcdef0123456789abcdef\n" +
    "-----BEGIN PRIVATE KEY-----\nMIIBVQ==\n-----END PRIVATE KEY-----\n" +
    "plain text";
  const res = redactSensitiveText(input);
  NodeAssert.equal(res.redacted, true);
  NodeAssert.ok(!res.text.includes("supersecret"));
  NodeAssert.ok(!res.text.includes("sk-1234567890abcdefghijklmnop"));
  NodeAssert.ok(!res.text.includes("hosttok123456"));
  NodeAssert.ok(!res.text.includes("ghtok123456"));
  NodeAssert.ok(!res.text.includes("tpk_0123456789abcdef"));
  NodeAssert.ok(!res.text.includes("MIIBVQ=="));
  NodeAssert.ok(res.text.includes("plain text"));
  NodeAssert.equal(
    loadAapSyncConfigFromEnv({
      AAP_SYNC_ENABLED: "true",
      AAP_SYNC_API_URL: "https://api.example.com?bad=1",
      AAP_SYNC_ORG_ID: "org-1",
      AAP_SYNC_PROJECT_ID: "proj-1",
      AAP_SYNC_DEVICE_ID: "dev-1",
      AAP_SYNC_TOKEN: "tok",
    }),
    null,
  );
});

void NodeTest.test(
  "buildAapSyncBatches chunks large threads (>100 turns, >512 KiB) before items",
  () => {
    const filler = "z".repeat(8192);
    const runs = Array.from({ length: 105 }, (_, i) => ({
      id: `run-${i + 1}`,
      ordinal: i + 1,
      provider: "codex",
      model: "gpt-5",
      status: "completed",
      requestedAt: "2026-12-25T00:00:01Z",
      completedAt: "2026-12-25T00:00:05Z",
    }));
    const messages = runs.map((r) => ({
      id: `msg-${r.id}`,
      runId: r.id,
      role: "user",
      text: `${r.id} ${filler}`,
      createdAt: "2026-12-25T00:00:02Z",
    }));
    const snapshot: AapSyncThreadSnapshot = {
      threadId: "thread-large",
      title: "Large thread",
      provider: "codex",
      model: "gpt-5",
      runtimeMode: "supervised",
      branch: null,
      isWorktree: false,
      parentThreadId: null,
      delegationId: null,
      deleted: false,
      runs,
      messages,
      items: [
        {
          id: "item-105",
          runId: "run-105",
          ordinal: 1,
          type: "tool_result",
          updatedAt: "2026-12-25T00:00:04Z",
          payloadJson: '{"ok":true}',
        },
      ],
    };
    const batches = buildAapSyncBatches(snapshot, 1, 0, "full_encrypted");
    NodeAssert.ok(batches.length >= 2);
    const seenTurns = new Set<string>();
    const seenItems: string[] = [];
    for (const b of batches) {
      NodeAssert.ok(b.turns.length <= 100);
      NodeAssert.ok(b.items.length <= 100);
      let bytes = 0;
      for (const t of b.turns) {
        bytes += Buffer.byteLength(t.prompt, "utf8");
        for (const m of t.messages) bytes += Buffer.byteLength(m, "utf8");
        seenTurns.add(t.client_turn_id);
      }
      for (const it of b.items) {
        NodeAssert.ok(seenTurns.has(it.client_turn_id));
        bytes += Buffer.byteLength(it.content_json, "utf8");
        seenItems.push(it.call_ref);
      }
      NodeAssert.ok(bytes <= 512 * 1024);
    }
    NodeAssert.equal(seenTurns.size, 105);
    NodeAssert.deepEqual(seenItems, ["item-105"]);
  },
);

void NodeTest.test(
  "scheduler pushes batches, persists acked cursor, honors 410 tombstone, and halts on 403",
  async () => {
    const tmp = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t3-aap-sync-"));
    const stateFile = NodePath.join(tmp, "state.json");
    const received: Record<string, unknown>[] = [];
    let mode: "normal" | "server_error" | "forbidden" = "normal";

    const server = NodeHttp.createServer((req, res) => {
      const chunks: Buffer[] = [];
      req.on("data", (c: Buffer) => chunks.push(c));
      req.on("end", () => {
        const body = JSON.parse(Buffer.concat(chunks).toString("utf8")) as Record<string, unknown>;
        received.push(body);
        if (mode === "server_error") {
          res.writeHead(503, { "content-type": "application/json" });
          res.end(JSON.stringify({ error: "unavailable" }));
          return;
        }
        if (mode === "forbidden") {
          res.writeHead(403, { "content-type": "application/json" });
          res.end(JSON.stringify({ error: "forbidden" }));
          return;
        }
        if (body.external_session_id === "thread-child") {
          res.writeHead(410, { "content-type": "application/json" });
          res.end(JSON.stringify({ error: "gone" }));
          return;
        }
        const items = (body.items as Array<{ client_seq: number }>) ?? [];
        const maxSeq = items.reduce((m, it) => Math.max(m, it.client_seq), 0);
        res.writeHead(200, { "content-type": "application/json" });
        res.end(
          JSON.stringify({
            server_acked_seq: maxSeq,
            session_id: "850788e6-1935-499b-a67a-10df3583a6e1",
            effective_sync_mode: "transcript_only",
            items_inserted: items.length,
            items_deduplicated: 0,
          }),
        );
      });
    });

    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const addr = server.address();
    NodeAssert.ok(addr && typeof addr === "object");

    const config: AapSyncConfig = {
      enabled: true,
      apiUrl: `http://127.0.0.1:${addr.port}`,
      orgId: "org-1",
      projectId: "proj-1",
      deviceId: "dev-1",
      token: "tok",
      origin: "http://localhost:5173",
      spkiHeader: "a".repeat(64),
      clientCertPemPath: undefined,
      serverCaPemPath: undefined,
      syncMode: "full_encrypted",
      stateFile,
      debounceMs: 50,
    };

    try {
      const snapshots = new Map<string, AapSyncThreadSnapshot>([
        ["thread-parent", sampleSnapshot("thread-parent")],
        ["thread-child", sampleSnapshot("thread-child", "thread-parent")],
      ]);
      const parentSnapshot = snapshots.get("thread-parent")!;
      snapshots.set("thread-parent", {
        ...parentSnapshot,
        runs: parentSnapshot.runs.map((run) => ({ ...run, status: "running", completedAt: null })),
      });
      const grants = new Map<string, string>();
      let stopped = false;
      const scheduler = new AapHistorySyncScheduler(
        config,
        async (id) => snapshots.get(id) ?? null,
        undefined,
        {
          grant(id, run, receipt) {
            if (run && receipt?.effective_sync_mode === "transcript_only") grants.set(id, run);
            else grants.delete(id);
          },
          stop() {
            stopped = true;
            grants.clear();
          },
        },
      );
      scheduler.enqueue("thread-parent");
      scheduler.enqueue("thread-child");
      await scheduler.flush();

      NodeAssert.deepEqual([...grants], [["thread-parent", "run-1"]]);
      NodeAssert.equal(received.length, 2);
      const parent = received[0]!;
      NodeAssert.ok(!String(parent.title).includes("topsecret999"));
      NodeAssert.equal(parent.delegated_runtime_mode, "auto_accept_edits");
      const child = received[1]!;
      NodeAssert.equal(child.parent_external_session_id, "thread-parent");

      // Re-enqueue tombstoned child -> skipped locally without HTTP request.
      received.length = 0;
      scheduler.enqueue("thread-child");
      await scheduler.flush();
      NodeAssert.equal(received.length, 0);

      // 503 defers retry with backoff instead of tight-looping inside flush().
      mode = "server_error";
      received.length = 0;
      const retrySnapshot = sampleSnapshot("thread-retry");
      snapshots.set("thread-retry", retrySnapshot);
      scheduler.enqueue("thread-retry");
      await scheduler.flush();
      NodeAssert.equal(received.length, 1);
      NodeAssert.equal(scheduler.halted, false);

      // 403 halts scheduler fail-closed.
      mode = "forbidden";
      scheduler.enqueue("thread-parent");
      await scheduler.flush();
      NodeAssert.equal(scheduler.halted, true);
      NodeAssert.equal(stopped, true);
      NodeAssert.equal(grants.size, 0);

      const preview = buildAapSyncBatches(sampleSnapshot("thread-x"), 1, 0, "full_encrypted");
      NodeAssert.equal(preview.length, 1);
      NodeAssert.equal(preview[0]!.items[0]!.redacted, true);
      scheduler.dispose();
    } finally {
      server.close();
      NodeFS.rmSync(tmp, { recursive: true, force: true });
    }
  },
);

void NodeTest.test(
  "buildAapSyncBatches marks turn truncated when assistant messages exceed cap",
  () => {
    const base = sampleSnapshot("thread-trunc");
    const extra = Array.from({ length: 66 }, (_, i) => ({
      id: `msg-extra-${i}`,
      runId: "run-1",
      role: "assistant",
      text: `reply-${i}`,
      createdAt: "2026-12-25T00:00:05Z",
    }));
    const batches = buildAapSyncBatches(
      { ...base, messages: [...base.messages, ...extra] },
      1,
      0,
      "full_encrypted",
    );
    const turn = batches[0]!.turns[0]!;
    NodeAssert.equal(turn.messages.length, 64);
    NodeAssert.equal(turn.truncated, true);
  },
);

void NodeTest.test(
  "sanitizes workspace_ref branch control chars and rejects malformed SPKI header",
  () => {
    const base = sampleSnapshot("thread-ctrl");
    const batches = buildAapSyncBatches(
      { ...base, branch: "feat/\r\nmain\x00test" },
      1,
      0,
      "full_encrypted",
    );
    NodeAssert.equal(batches[0]!.workspace_ref?.branch, "feat/maintest");

    const badCfg = loadAapSyncConfigFromEnv({
      AAP_SYNC_ENABLED: "true",
      AAP_SYNC_API_URL: "http://127.0.0.1:8080",
      AAP_SYNC_ORG_ID: "org-1",
      AAP_SYNC_PROJECT_ID: "proj-1",
      AAP_SYNC_DEVICE_ID: "dev-1",
      AAP_SYNC_TOKEN: "tok",
      AAP_SYNC_SPKI_HEADER: "not-hex",
    });
    NodeAssert.equal(badCfg, null);

    const okCfg = loadAapSyncConfigFromEnv({
      AAP_SYNC_ENABLED: "true",
      AAP_SYNC_API_URL: "http://127.0.0.1:8080",
      AAP_SYNC_ORG_ID: "org-1",
      AAP_SYNC_PROJECT_ID: "proj-1",
      AAP_SYNC_DEVICE_ID: "dev-1",
      AAP_SYNC_TOKEN: "tok",
      AAP_SYNC_SPKI_HEADER: "A".repeat(64),
    });
    NodeAssert.equal(okCfg?.spkiHeader, "a".repeat(64));
  },
);

void NodeTest.test(
  "AAP_SYNC_REDACT_ENV_KEYS validates keys, scrubs custom secrets and sync token, and retries HTTP 408",
  async () => {
    const customSecret = "CUSTOM_T3_SECRET_VALUE_987";
    const syncToken = "t3-sync-session-token-12345";

    NodeAssert.equal(
      loadAapSyncConfigFromEnv({
        AAP_SYNC_ENABLED: "true",
        AAP_SYNC_API_URL: "http://127.0.0.1:8080",
        AAP_SYNC_ORG_ID: "org-1",
        AAP_SYNC_PROJECT_ID: "proj-1",
        AAP_SYNC_DEVICE_ID: "dev-1",
        AAP_SYNC_TOKEN: syncToken,
        AAP_SYNC_REDACT_ENV_KEYS: "INVALID-KEY!",
      }),
      null,
    );

    const cfg = loadAapSyncConfigFromEnv({
      AAP_SYNC_ENABLED: "true",
      AAP_SYNC_API_URL: "http://127.0.0.1:8080",
      AAP_SYNC_ORG_ID: "org-1",
      AAP_SYNC_PROJECT_ID: "proj-1",
      AAP_SYNC_DEVICE_ID: "dev-1",
      AAP_SYNC_TOKEN: syncToken,
      AAP_SYNC_REDACT_ENV_KEYS: "MY_CUSTOM_KEY,SHORT_KEY",
      MY_CUSTOM_KEY: customSecret,
      SHORT_KEY: "abc",
    });
    NodeAssert.ok(cfg);
    const base = sampleSnapshot("thread-custom-redact");
    const snapshot: AapSyncThreadSnapshot = {
      ...base,
      title: `Title with ${customSecret}`,
      messages: [
        {
          id: "msg-1",
          runId: "run-1",
          role: "user",
          text: `Prompt with ${customSecret} and ${syncToken}`,
          createdAt: "2026-12-25T00:00:02Z",
        },
      ],
      items: [
        {
          id: "item-1",
          runId: "run-1",
          ordinal: 1,
          type: "command_execution",
          updatedAt: "2026-12-25T00:00:05Z",
          payloadJson: JSON.stringify({ cmd: `echo ${customSecret} ${syncToken}` }),
        },
      ],
    };
    const batches = buildAapSyncBatches(snapshot, 1, 0, "full_encrypted", cfg.redactSecretValues);
    NodeAssert.ok(!String(batches[0]!.title).includes(customSecret));
    NodeAssert.ok(!batches[0]!.turns[0]!.prompt.includes(customSecret));
    NodeAssert.ok(!batches[0]!.turns[0]!.prompt.includes(syncToken));
    NodeAssert.ok(!batches[0]!.items[0]!.content_json.includes(customSecret));
    NodeAssert.ok(!batches[0]!.items[0]!.content_json.includes(syncToken));
    NodeAssert.equal(batches[0]!.items[0]!.redacted, true);

    // HTTP 408 is treated as transient backoff rather than terminal rejection.
    const tmp = NodeFS.mkdtempSync(NodePath.join(NodeOS.tmpdir(), "t3-aap-408-"));
    const stateFile = NodePath.join(tmp, "state.json");
    let hits = 0;
    const server = NodeHttp.createServer((_req, res) => {
      hits += 1;
      res.writeHead(408, { "content-type": "application/json" });
      res.end(JSON.stringify({ error: "timeout" }));
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    const addr = server.address();
    NodeAssert.ok(addr && typeof addr === "object");
    const scheduler = new AapHistorySyncScheduler(
      { ...cfg, apiUrl: `http://127.0.0.1:${addr.port}`, stateFile, debounceMs: 50 },
      async () => snapshot,
    );
    try {
      scheduler.enqueue(snapshot.threadId);
      await scheduler.flush();
      NodeAssert.equal(hits, 1);
      NodeAssert.equal(scheduler.halted, false);
      scheduler.dispose();
    } finally {
      server.close();
      NodeFS.rmSync(tmp, { recursive: true, force: true });
    }
  },
);

void NodeTest.test(
  "history attributes AAP user messages to the web and preserves local turns",
  () => {
    const snapshot = sampleSnapshot("thread-web");
    const origin = (role: string) =>
      buildAapSyncBatches(
        {
          ...snapshot,
          messages: snapshot.messages.map((m) =>
            m.role === role ? { ...m, id: "aap-command:example" } : m,
          ),
        },
        1,
        0,
        "full_encrypted",
      )[0]?.turns[0]?.source_origin;
    NodeAssert.equal(origin("user"), "remote_web");
    NodeAssert.equal(origin("assistant"), "local_ui");
  },
);

void NodeTest.test(
  "history HTTP receipts enforce a byte cap and preserve terminal status without following redirects",
  async () => {
    const cap = 256 * 1024;
    const valid = JSON.stringify({ server_acked_seq: 7 });
    let response: (res: NodeHttp.ServerResponse) => void = () => {};
    let requests = 0;
    const server = NodeHttp.createServer((req, res) => {
      requests++;
      req.resume();
      response(res);
    });
    await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
    try {
      const addr = server.address();
      NodeAssert.ok(addr && typeof addr === "object");
      const cfg = loadAapSyncConfigFromEnv({
        AAP_SYNC_ENABLED: "true",
        AAP_SYNC_API_URL: "http://127.0.0.1:" + addr.port,
        AAP_SYNC_ORG_ID: "org",
        AAP_SYNC_PROJECT_ID: "project",
        AAP_SYNC_DEVICE_ID: "device",
        AAP_SYNC_TOKEN: "test-session",
      })!;
      const batch = buildAapSyncBatches(sampleSnapshot("http"), 1, 0, "full_encrypted")[0]!;
      const send = () => pushAapSyncBatch(cfg, batch);
      response = (res) => res.end(valid.padEnd(cap));
      NodeAssert.equal((await send()).body.server_acked_seq, 7);
      response = (res) => {
        res.write(valid);
        res.end(" ".repeat(cap));
      };
      await NodeAssert.rejects(send(), /limit/);
      response = (res) =>
        res.end(JSON.stringify({ server_acked_seq: 1, body: "한".repeat(90000) }));
      await NodeAssert.rejects(send(), /limit/);
      for (const body of [
        "null",
        "[]",
        "{",
        "{}",
        '{"server_acked_seq":-1}',
        '{"server_acked_seq":"7"}',
      ]) {
        response = (res) => res.end(body);
        await NodeAssert.rejects(send(), /receipt/);
      }
      response = (res) => {
        res.writeHead(200, { "content-length": 100 });
        res.end(valid);
        res.socket?.destroySoon();
      };
      await NodeAssert.rejects(send());
      for (const status of [302, 403, 410, 503]) {
        const count = requests;
        response = (res) => {
          res.writeHead(status, { location: "/other" });
          res.flushHeaders();
        };
        NodeAssert.equal((await send()).status, status);
        NodeAssert.equal(requests, count + 1);
      }
    } finally {
      server.closeAllConnections();
      server.close();
    }
  },
);
