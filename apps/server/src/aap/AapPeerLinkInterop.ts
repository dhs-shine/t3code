import assert from "node:assert/strict";
import * as NodeCrypto from "node:crypto";
import { MCP_PEER_LINK_SOFTWARE_ID, type AuthMcpClientAccess } from "@t3tools/contracts/auth";
import { NonNegativeInt, ThreadId } from "@t3tools/contracts/baseSchemas";
import { EnvironmentHttpApi } from "@t3tools/contracts/environmentHttp";
import {
  OrchestrationV2GetTurnItemResult,
  OrchestrationV2ThreadHistoryPage,
  OrchestrationV2ThreadStreamItem,
} from "@t3tools/contracts/orchestrationV2";
import {
  OrchestratorMcpCapabilitiesResult,
  OrchestratorMcpFailure,
  OrchestratorMcpThreadListResult,
  OrchestratorMcpThreadReadPage,
  OrchestratorMcpThreadReadResult,
  OrchestratorMcpThreadWaitResult,
} from "@t3tools/contracts/orchestratorMcp";
import {
  PEER_LINK_THREAD_HISTORY_ROUTE,
  PEER_LINK_THREAD_ITEM_ROUTE,
  PEER_LINK_THREAD_STREAM_ROUTE,
} from "@t3tools/contracts/peerLink";
import { Project } from "@t3tools/contracts/project";
import { OrchestrationThreadSearchMatch } from "@t3tools/contracts/threadSearch";
import * as Effect from "effect/Effect";
import * as Redacted from "effect/Redacted";
import * as Schema from "effect/Schema";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpApi from "effect/http-api/HttpApi";
import * as HttpApiClient from "effect/http-api/HttpApiClient";

import { linkedSnapshotHash } from "../peer/linkedSnapshotHash.ts";

const PeerHttpApi = HttpApi.make(EnvironmentHttpApi.identifier)
  .add(EnvironmentHttpApi.groups.metadata)
  .add(EnvironmentHttpApi.groups.mcpOAuth)
  .annotateMerge(EnvironmentHttpApi.annotations);

const LINK_REDIRECT_URI = "http://127.0.0.1/t3code-peer-link";
const MCP_PROTOCOL_VERSION = "2025-06-18";

const decodeStreamItem = Schema.decodeUnknownSync(
  Schema.fromJsonString(Schema.toCodecJson(OrchestrationV2ThreadStreamItem)),
);
const decodeHistoryPage = Schema.decodeUnknownSync(
  Schema.fromJsonString(Schema.toCodecJson(OrchestrationV2ThreadHistoryPage)),
);
const decodeItem = Schema.decodeUnknownSync(
  Schema.fromJsonString(Schema.toCodecJson(OrchestrationV2GetTurnItemResult)),
);
const decodeProject = Schema.decodeUnknownSync(Schema.fromJsonString(Schema.toCodecJson(Project)));
const decodeProjectList = Schema.decodeUnknownSync(
  Schema.fromJsonString(
    Schema.toCodecJson(
      Schema.Struct({
        projects: Schema.Array(Project),
        nextCursor: Schema.NullOr(NonNegativeInt),
      }),
    ),
  ),
);
const decodeThreadList = Schema.decodeUnknownSync(
  Schema.fromJsonString(Schema.toCodecJson(OrchestratorMcpThreadListResult)),
);
const decodeThreadReadResult = Schema.decodeUnknownSync(
  Schema.fromJsonString(Schema.toCodecJson(OrchestratorMcpThreadReadResult)),
);
const decodeThreadReadPage = Schema.decodeUnknownSync(
  Schema.fromJsonString(Schema.toCodecJson(OrchestratorMcpThreadReadPage)),
);
const decodeCapabilities = Schema.decodeUnknownSync(
  Schema.fromJsonString(Schema.toCodecJson(OrchestratorMcpCapabilitiesResult)),
);
const decodeThreadSearch = Schema.decodeUnknownSync(
  Schema.fromJsonString(
    Schema.toCodecJson(
      Schema.Struct({
        currentThreadId: Schema.optional(Schema.NullOr(ThreadId)),
        matches: Schema.Array(
          Schema.Struct({
            threadId: OrchestrationThreadSearchMatch.fields.threadId,
            projectId: OrchestrationThreadSearchMatch.fields.projectId,
            title: Schema.String,
            link: Schema.optional(Schema.String),
            source: Schema.Literals(["title", "user", "assistant"]),
            snippet: Schema.optional(OrchestrationThreadSearchMatch.fields.snippet),
            messageCreatedAt: Schema.optional(
              OrchestrationThreadSearchMatch.fields.messageCreatedAt,
            ),
          }),
        ),
      }),
    ),
  ),
);
const decodeThreadWait = Schema.decodeUnknownSync(
  Schema.fromJsonString(Schema.toCodecJson(OrchestratorMcpThreadWaitResult)),
);
const decodeMcpFailure = Schema.decodeUnknownSync(
  Schema.fromJsonString(
    Schema.Struct({
      code: OrchestratorMcpFailure.fields.code,
      message: Schema.String,
    }),
  ),
);

interface McpCallEnvelope {
  readonly result?: {
    readonly content: ReadonlyArray<{ readonly type: string; readonly text?: string }>;
    readonly isError?: boolean;
  };
  readonly error?: { readonly code: number; readonly message: string };
}

async function callMcpTool(
  origin: string,
  token: string,
  sessionId: string,
  id: number,
  name: string,
  args: Record<string, unknown>,
): Promise<{ readonly text: string; readonly isError: boolean }> {
  const resp = await fetch(`${origin}/mcp`, {
    method: "POST",
    headers: {
      accept: "application/json, text/event-stream",
      authorization: `Bearer ${token}`,
      "content-type": "application/json",
      "mcp-session-id": sessionId,
      "mcp-protocol-version": MCP_PROTOCOL_VERSION,
      "t3-mode-limit": "full-access/plan",
    },
    body: JSON.stringify({
      jsonrpc: "2.0",
      id,
      method: "tools/call",
      params: { name, arguments: args },
    }),
  });
  assert.equal(resp.status, 200, `${name} failed with HTTP ${resp.status}`);
  assert.ok(resp.headers.get("t3-link-expires-at"), `${name} missing t3-link-expires-at`);
  const body = (await resp.json()) as McpCallEnvelope;
  assert.equal(body.error, undefined, `${name} returned JSON-RPC error: ${JSON.stringify(body.error)}`);
  assert.ok(body.result, `${name} returned no result`);
  const text = body.result.content.map((part) => part.text ?? "").join("");
  return { text, isError: body.result.isError === true };
}

async function readFirstSseDataFrame(url: string, token: string): Promise<string> {
  const controller = new AbortController();
  const resp = await fetch(url, {
    headers: { authorization: `Bearer ${token}` },
    signal: controller.signal,
  });
  assert.equal(resp.status, 200, `SSE failed with ${resp.status}`);
  assert.ok(resp.headers.get("t3-link-expires-at"), "missing t3-link-expires-at header");
  const reader = resp.body?.getReader();
  assert.ok(reader, "missing response body reader");
  const decoder = new TextDecoder();
  let buf = "";
  try {
    while (!buf.includes("\n\n")) {
      const { value, done } = await reader.read();
      if (done) break;
      buf += decoder.decode(value, { stream: true });
    }
  } finally {
    controller.abort();
    try {
      await reader.cancel();
    } catch {
      // Ignore abort cancellation noise.
    }
  }
  const line = buf
    .split("\n")
    .find((l) => l.startsWith("data:"))
    ?.slice("data:".length)
    .trim();
  assert.ok(line, `no SSE data frame in: ${buf}`);
  return line;
}

export interface AapPeerLinkInteropInput {
  readonly baseUrl: string;
  readonly pairingCode: string;
  readonly access: AuthMcpClientAccess;
  readonly threadId: string;
  readonly historyCursor: string;
  readonly resource?: string;
}

/**
 * Exercises T3 Code's actual `HttpApiClient(PeerHttpApi)` and Effect Schema decoders end-to-end
 * against a live AAP Peer Link server: discovery -> OAuth register -> pairing-code decision ->
 * PKCE S256 token exchange -> /mcp -> /api/links/thread/{stream,history,item} -> RFC 7009 revoke.
 */
export async function runAapPeerLinkInterop(input: AapPeerLinkInteropInput): Promise<{
  readonly environmentId: string;
  readonly turnItemCount: number;
}> {
  const origin = new URL(input.baseUrl).origin;
  const resource = input.resource ?? `${origin}/mcp`;

  const result = await Effect.runPromise(
    Effect.gen(function* () {
      const client = yield* HttpApiClient.make(PeerHttpApi, { baseUrl: origin });
      const descriptor = yield* client.metadata.descriptor();
      assert.equal(descriptor.capabilities.mcpModeLimitHeader, true);
      assert.equal(descriptor.capabilities.linkFence, true);
      assert.equal(descriptor.capabilities.linkThreadStream, true);

      const protectedMeta = yield* client.mcpOAuth.protectedResource();
      assert.ok(protectedMeta.resource.endsWith("/mcp"));
      const mcpProtectedMeta = yield* client.mcpOAuth.mcpProtectedResource();
      assert.equal(mcpProtectedMeta.resource, protectedMeta.resource);
      const authServerMeta = yield* client.mcpOAuth.authorizationServer();
      assert.ok(authServerMeta.code_challenge_methods_supported.includes("S256"));

      const registered = yield* client.mcpOAuth.register({
        payload: {
          client_name: "T3 Code · Interop E2E",
          redirect_uris: [LINK_REDIRECT_URI],
          software_id: MCP_PEER_LINK_SOFTWARE_ID,
        },
      });
      const verifier = NodeCrypto.randomBytes(32).toString("base64url");
      const challenge = NodeCrypto.createHash("sha256").update(verifier).digest("base64url");
      const state = NodeCrypto.randomBytes(16).toString("base64url");

      const decided = yield* client.mcpOAuth.decision({
        headers: {},
        payload: {
          authorization: {
            response_type: "code",
            client_id: registered.client_id,
            redirect_uri: LINK_REDIRECT_URI,
            code_challenge: challenge,
            code_challenge_method: "S256",
            state: Redacted.make(state),
            resource,
          },
          decision: {
            _tag: "pairing-code",
            access: input.access,
            code: input.pairingCode,
          },
        },
      });

      const redirect = new URL(decided.redirectTo);
      const code = redirect.searchParams.get("code");
      assert.ok(code, "missing authorization code in redirectTo");
      assert.equal(redirect.searchParams.get("state"), state);

      const issued = yield* client.mcpOAuth.token({
        payload: {
          grant_type: "authorization_code",
          code: Redacted.make(code),
          redirect_uri: LINK_REDIRECT_URI,
          client_id: registered.client_id,
          code_verifier: Redacted.make(verifier),
          resource,
        },
      });
      assert.ok(issued.access_token.startsWith("tpk_"));

      return {
        client,
        environmentId: descriptor.environmentId,
        token: issued.access_token,
      };
    }).pipe(Effect.provide(FetchHttpClient.layer)),
  );

  // Exercise /mcp JSON-RPC initialize -> notifications/initialized -> tools/list -> tools/call
  const initResp = await fetch(`${origin}/mcp`, {
    method: "POST",
    headers: {
      accept: "application/json, text/event-stream",
      authorization: `Bearer ${result.token}`,
      "content-type": "application/json",
      "t3-mode-limit": "full-access/plan",
    },
    body: JSON.stringify({
      jsonrpc: "2.0",
      id: 0,
      method: "initialize",
      params: {
        protocolVersion: MCP_PROTOCOL_VERSION,
        capabilities: {},
        clientInfo: { name: "t3code-peer", version: "1" },
      },
    }),
  });
  assert.equal(initResp.status, 200);
  const mcpSessionId = initResp.headers.get("mcp-session-id");
  assert.ok(mcpSessionId, "missing mcp-session-id header");
  assert.ok(initResp.headers.get("t3-link-expires-at"));

  const notifyResp = await fetch(`${origin}/mcp`, {
    method: "POST",
    headers: {
      accept: "application/json, text/event-stream",
      authorization: `Bearer ${result.token}`,
      "content-type": "application/json",
      "mcp-session-id": mcpSessionId,
      "mcp-protocol-version": MCP_PROTOCOL_VERSION,
      "t3-mode-limit": "full-access/plan",
    },
    body: JSON.stringify({ jsonrpc: "2.0", method: "notifications/initialized" }),
  });
  assert.equal(notifyResp.status, 202);

  const listToolsResp = await fetch(`${origin}/mcp`, {
    method: "POST",
    headers: {
      accept: "application/json, text/event-stream",
      authorization: `Bearer ${result.token}`,
      "content-type": "application/json",
      "mcp-session-id": mcpSessionId,
      "mcp-protocol-version": MCP_PROTOCOL_VERSION,
    },
    body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: "tools/list" }),
  });
  assert.equal(listToolsResp.status, 200);
  const toolsBody = (await listToolsResp.json()) as {
    readonly result?: { readonly tools: ReadonlyArray<{ readonly name: string }> };
  };
  const toolNames = new Set((toolsBody.result?.tools ?? []).map((t) => t.name));
  for (const requiredTool of [
    "orchestrator_capabilities",
    "t3_project_list",
    "t3_project_read",
    "t3_thread_list",
    "t3_thread_read",
    "t3_thread_search",
    "t3_thread_wait",
    "aap_list_sessions",
    "aap_get_session",
    "aap_get_delegations",
  ]) {
    assert.ok(toolNames.has(requiredTool), `missing advertised tool ${requiredTool}`);
  }

  // Native T3 read-only peer-forwarding tools decoded with T3 Code's actual Effect Schemas
  const capsCall = await callMcpTool(
    origin,
    result.token,
    mcpSessionId,
    11,
    "orchestrator_capabilities",
    {},
  );
  assert.equal(capsCall.isError, false);
  const caps = decodeCapabilities(capsCall.text);
  assert.equal(caps.providers.length, 0);
  assert.equal(caps.features.incrementalThreadRead, true);
  assert.equal(caps.features.threadManagement, false);
  const aapSessionsCall = await callMcpTool(
    origin,
    result.token,
    mcpSessionId,
    2,
    "aap_list_sessions",
    { limit: 10 },
  );
  assert.equal(aapSessionsCall.isError, false);

  const projectListCall = await callMcpTool(
    origin,
    result.token,
    mcpSessionId,
    3,
    "t3_project_list",
    { limit: 20 },
  );
  assert.equal(projectListCall.isError, false);
  const projectList = decodeProjectList(projectListCall.text);
  assert.equal(projectList.projects.length, 1);
  const boundProject = projectList.projects[0]!;

  const projectReadCall = await callMcpTool(
    origin,
    result.token,
    mcpSessionId,
    4,
    "t3_project_read",
    { projectId: boundProject.id },
  );
  assert.equal(projectReadCall.isError, false);
  const readProject = decodeProject(projectReadCall.text);
  assert.equal(readProject.id, boundProject.id);

  const threadListCall = await callMcpTool(
    origin,
    result.token,
    mcpSessionId,
    5,
    "t3_thread_list",
    { projectId: boundProject.id, limit: 20 },
  );
  assert.equal(threadListCall.isError, false);
  const threadList = decodeThreadList(threadListCall.text);
  assert.ok(
    threadList.threads.some((t) => t.threadId === input.threadId),
    `expected thread ${input.threadId} in t3_thread_list`,
  );

  // PeerForwarding.ts newest-page read (beforePosition: Number.MAX_SAFE_INTEGER)
  const threadReadNewestCall = await callMcpTool(
    origin,
    result.token,
    mcpSessionId,
    6,
    "t3_thread_read",
    { threadId: input.threadId, beforePosition: Number.MAX_SAFE_INTEGER, limit: 10 },
  );
  assert.equal(threadReadNewestCall.isError, false);
  const threadReadNewest = decodeThreadReadResult(threadReadNewestCall.text);
  decodeThreadReadPage(threadReadNewestCall.text);
  assert.equal(threadReadNewest.thread.threadId, input.threadId);
  assert.ok(threadReadNewest.items.length >= 1);

  // Activity view from start (afterPosition: -1)
  const threadReadActivityCall = await callMcpTool(
    origin,
    result.token,
    mcpSessionId,
    7,
    "t3_thread_read",
    { threadId: input.threadId, afterPosition: -1, view: "activity", limit: 20 },
  );
  assert.equal(threadReadActivityCall.isError, false);
  const threadReadActivity = decodeThreadReadResult(threadReadActivityCall.text);
  assert.ok(threadReadActivity.items.length >= 1);

  // Single-item text slice (itemId + textOffset + maxCharsPerItem)
  const sliceTargetId = threadReadActivity.items[0]!.itemId;
  const threadReadSliceCall = await callMcpTool(
    origin,
    result.token,
    mcpSessionId,
    8,
    "t3_thread_read",
    { threadId: input.threadId, itemId: sliceTargetId, textOffset: 0, maxCharsPerItem: 5 },
  );
  assert.equal(threadReadSliceCall.isError, false);
  const threadReadSlice = decodeThreadReadResult(threadReadSliceCall.text);
  assert.equal(threadReadSlice.items.length, 1);

  // Search bound project threads by title
  const titleQuery = threadReadNewest.thread.title.slice(0, 8).trim() || "Session";
  const threadSearchCall = await callMcpTool(
    origin,
    result.token,
    mcpSessionId,
    12,
    "t3_thread_search",
    { query: titleQuery, projectId: boundProject.id, limit: 10 },
  );
  assert.equal(threadSearchCall.isError, false);
  const threadSearch = decodeThreadSearch(threadSearchCall.text);
  assert.ok(
    threadSearch.matches.some((m) => m.threadId === input.threadId),
    `expected thread ${input.threadId} in t3_thread_search`,
  );

  // Non-blocking thread wait status check
  const threadWaitCall = await callMcpTool(
    origin,
    result.token,
    mcpSessionId,
    13,
    "t3_thread_wait",
    { threadId: input.threadId },
  );
  assert.equal(threadWaitCall.isError, false);
  const threadWait = decodeThreadWait(threadWaitCall.text);
  assert.equal(threadWait.threadId, input.threadId);

  // Missing thread returns OrchestratorMcpFailure code "thread_not_found"
  const missingThreadCall = await callMcpTool(
    origin,
    result.token,
    mcpSessionId,
    9,
    "t3_thread_read",
    { threadId: NodeCrypto.randomUUID() },
  );
  assert.equal(missingThreadCall.isError, true);
  assert.equal(decodeMcpFailure(missingThreadCall.text).code, "thread_not_found");

  // Mutating tool returns OrchestratorMcpFailure code "capability_denied"
  const refusedWriteCall = await callMcpTool(
    origin,
    result.token,
    mcpSessionId,
    10,
    "t3_thread_send",
    { threadId: input.threadId, message: "should be refused" },
  );
  assert.equal(refusedWriteCall.isError, true);
  assert.equal(decodeMcpFailure(refusedWriteCall.text).code, "capability_denied");

  // Exercise /api/links/thread/stream (snapshot + ifSnapshotMatches -> synchronized)
  const snapRaw = await readFirstSseDataFrame(
    `${origin}${PEER_LINK_THREAD_STREAM_ROUTE}?thread=${encodeURIComponent(input.threadId)}`,
    result.token,
  );
  const snap = decodeStreamItem(snapRaw);
  assert.equal(snap.kind, "snapshot");
  const snapHash = linkedSnapshotHash(snapRaw);

  const syncRaw = await readFirstSseDataFrame(
    `${origin}${PEER_LINK_THREAD_STREAM_ROUTE}?thread=${encodeURIComponent(input.threadId)}&ifSnapshotMatches=${snapHash}`,
    result.token,
  );
  const sync = decodeStreamItem(syncRaw);
  assert.equal(sync.kind, "synchronized");

  // Exercise /api/links/thread/history and /api/links/thread/item
  const histResp = await fetch(
    `${origin}${PEER_LINK_THREAD_HISTORY_ROUTE}?thread=${encodeURIComponent(input.threadId)}&cursor=${encodeURIComponent(input.historyCursor)}`,
    { headers: { authorization: `Bearer ${result.token}` } },
  );
  assert.equal(histResp.status, 200);
  const hist = decodeHistoryPage(await histResp.text());
  assert.ok(hist.items.length >= 1);

  const firstItemId = snap.projection.turnItems[0]?.id;
  assert.ok(firstItemId, "expected at least one turn item");
  const itemResp = await fetch(
    `${origin}${PEER_LINK_THREAD_ITEM_ROUTE}?thread=${encodeURIComponent(input.threadId)}&item=${encodeURIComponent(firstItemId)}`,
    { headers: { authorization: `Bearer ${result.token}` } },
  );
  assert.equal(itemResp.status, 200);
  const item = decodeItem(await itemResp.text());
  assert.ok(item.item !== null);

  // Exercise RFC 7009 revoke via HttpApiClient and confirm immediate 401
  await Effect.runPromise(
    result.client.mcpOAuth
      .revoke({ payload: { token: Redacted.make(result.token) } })
      .pipe(Effect.provide(FetchHttpClient.layer)),
  );
  const afterRevoke = await fetch(`${origin}/mcp`, {
    method: "POST",
    headers: {
      authorization: `Bearer ${result.token}`,
      "content-type": "application/json",
    },
    body: JSON.stringify({ jsonrpc: "2.0", id: 2, method: "tools/list" }),
  });
  assert.equal(afterRevoke.status, 401);

  return {
    environmentId: result.environmentId,
    turnItemCount: snap.projection.turnItems.length,
  };
}

// Allow direct CLI invocation from cross-language E2E tests.
if (process.env.AAP_LIVE_PEER_URL && process.env.AAP_LIVE_PAIRING_CODE && process.env.AAP_LIVE_THREAD_ID) {
  const out = await runAapPeerLinkInterop({
    baseUrl: process.env.AAP_LIVE_PEER_URL,
    pairingCode: process.env.AAP_LIVE_PAIRING_CODE,
    access: (process.env.AAP_LIVE_ACCESS as AuthMcpClientAccess | undefined) ?? "read-only",
    threadId: process.env.AAP_LIVE_THREAD_ID,
    historyCursor: process.env.AAP_LIVE_HISTORY_CURSOR ?? "before:2",
    ...(process.env.AAP_LIVE_RESOURCE ? { resource: process.env.AAP_LIVE_RESOURCE } : {}),
  });
  console.log(JSON.stringify(out));
}
