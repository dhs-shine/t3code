import assert from "node:assert/strict";
import * as NodeCrypto from "node:crypto";
import { MCP_PEER_LINK_SOFTWARE_ID, type AuthMcpClientAccess } from "@t3tools/contracts/auth";
import { EnvironmentHttpApi } from "@t3tools/contracts/environmentHttp";
import {
  OrchestrationV2GetTurnItemResult,
  OrchestrationV2ThreadHistoryPage,
  OrchestrationV2ThreadStreamItem,
} from "@t3tools/contracts/orchestrationV2";
import {
  PEER_LINK_THREAD_HISTORY_ROUTE,
  PEER_LINK_THREAD_ITEM_ROUTE,
  PEER_LINK_THREAD_STREAM_ROUTE,
} from "@t3tools/contracts/peerLink";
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

const decodeStreamItem = Schema.decodeUnknownSync(
  Schema.fromJsonString(Schema.toCodecJson(OrchestrationV2ThreadStreamItem)),
);
const decodeHistoryPage = Schema.decodeUnknownSync(
  Schema.fromJsonString(Schema.toCodecJson(OrchestrationV2ThreadHistoryPage)),
);
const decodeItem = Schema.decodeUnknownSync(
  Schema.fromJsonString(Schema.toCodecJson(OrchestrationV2GetTurnItemResult)),
);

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

  // Exercise /mcp JSON-RPC initialize + tools/call
  const mcpResp = await fetch(`${origin}/mcp`, {
    method: "POST",
    headers: {
      authorization: `Bearer ${result.token}`,
      "content-type": "application/json",
      "t3-mode-limit": "full-access/plan",
    },
    body: JSON.stringify({
      jsonrpc: "2.0",
      id: 1,
      method: "tools/call",
      params: { name: "aap_list_sessions", arguments: { limit: 10 } },
    }),
  });
  assert.equal(mcpResp.status, 200);
  assert.ok(mcpResp.headers.get("t3-link-expires-at"));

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
