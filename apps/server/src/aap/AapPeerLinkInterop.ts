import * as NodeAssert from "node:assert/strict";
import * as NodeCrypto from "node:crypto";
import * as EffectNodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import type { AuthMcpClientAccess } from "@t3tools/contracts/auth";
import {
  EnvironmentId,
  NonNegativeInt,
  ThreadId,
  TurnItemId,
} from "@t3tools/contracts/baseSchemas";
import type { ExecutionEnvironmentDescriptor } from "@t3tools/contracts/environment";
import { EnvironmentHttpApi } from "@t3tools/contracts/environmentHttp";
import {
  OrchestratorMcpCapabilitiesResult,
  OrchestratorMcpThreadListResult,
  OrchestratorMcpThreadReadPage,
  OrchestratorMcpThreadReadResult,
  OrchestratorMcpThreadWaitResult,
} from "@t3tools/contracts/orchestratorMcp";
import { PEER_LINK_THREAD_STREAM_ROUTE } from "@t3tools/contracts/peerLink";
import { Project } from "@t3tools/contracts/project";
import { OrchestrationThreadSearchMatch } from "@t3tools/contracts/threadSearch";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Logger from "effect/Logger";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import * as FetchHttpClient from "effect/http/FetchHttpClient";
import * as HttpApi from "effect/http-api/HttpApi";
import * as HttpApiClient from "effect/http-api/HttpApiClient";

import * as ServerSecretStore from "../auth/ServerSecretStore.ts";
import * as ServerConfig from "../config.ts";
import * as ServerEnvironment from "../environment/ServerEnvironment.ts";
import { linkedSnapshotHash } from "../peer/linkedSnapshotHash.ts";
import * as PeerLinks from "../peer/PeerLinks.ts";
import * as PeerMcpClient from "../peer/PeerMcpClient.ts";
import * as PeerThreadRelay from "../peer/PeerThreadRelay.ts";
import * as Sqlite from "../persistence/Sqlite.ts";
import * as ServerSettings from "../serverSettings.ts";

const PeerHttpApi = HttpApi.make(EnvironmentHttpApi.identifier)
  .add(EnvironmentHttpApi.groups.metadata)
  .add(EnvironmentHttpApi.groups.mcpOAuth)
  .annotateMerge(EnvironmentHttpApi.annotations);

const ProjectListSchema = Schema.Struct({
  projects: Schema.Array(Project),
  nextCursor: Schema.NullOr(NonNegativeInt),
});

const ThreadSearchSchema = Schema.Struct({
  currentThreadId: Schema.optional(Schema.NullOr(ThreadId)),
  matches: Schema.Array(
    Schema.Struct({
      threadId: OrchestrationThreadSearchMatch.fields.threadId,
      projectId: OrchestrationThreadSearchMatch.fields.projectId,
      title: Schema.String,
      link: Schema.optional(Schema.String),
      source: Schema.Literals(["title", "user", "assistant"]),
      snippet: Schema.optional(OrchestrationThreadSearchMatch.fields.snippet),
      messageCreatedAt: Schema.optional(OrchestrationThreadSearchMatch.fields.messageCreatedAt),
    }),
  ),
});

async function readFirstSseDataFrame(url: string, token: string): Promise<string> {
  const controller = new AbortController();
  const resp = await fetch(url, {
    headers: { authorization: `Bearer ${token}` },
    signal: controller.signal,
  });
  NodeAssert.equal(resp.status, 200, `SSE failed with ${resp.status}`);
  NodeAssert.ok(resp.headers.get("t3-link-expires-at"), "missing t3-link-expires-at header");
  const reader = resp.body?.getReader();
  NodeAssert.ok(reader, "missing response body reader");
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
  NodeAssert.ok(line, `no SSE data frame in: ${buf}`);
  return line;
}

export interface AapPeerLinkInteropInput {
  readonly baseUrl: string;
  readonly pairingCode: string;
  readonly access: AuthMcpClientAccess;
  readonly threadId: string;
  readonly historyCursor: string;
}

// Exercise discovery, pairing, MCP, thread streaming and revocation against a live AAP server.
export async function runAapPeerLinkInterop(input: AapPeerLinkInteropInput): Promise<{
  readonly environmentId: string;
  readonly turnItemCount: number;
}> {
  const origin = new URL(input.baseUrl).origin;

  // 1. Verify OAuth & environment discovery endpoints through HttpApiClient(PeerHttpApi)
  const descriptor = await Effect.runPromise(
    Effect.gen(function* () {
      const client = yield* HttpApiClient.make(PeerHttpApi, { baseUrl: origin });
      const desc = yield* client.metadata.descriptor();
      NodeAssert.equal(desc.capabilities.mcpModeLimitHeader, true);
      NodeAssert.equal(desc.capabilities.linkFence, true);
      NodeAssert.equal(desc.capabilities.linkThreadStream, true);

      const protectedMeta = yield* client.mcpOAuth.protectedResource();
      NodeAssert.ok(protectedMeta.resource.endsWith("/mcp"));
      const mcpProtectedMeta = yield* client.mcpOAuth.mcpProtectedResource();
      NodeAssert.equal(mcpProtectedMeta.resource, protectedMeta.resource);
      const authServerMeta = yield* client.mcpOAuth.authorizationServer();
      NodeAssert.ok(authServerMeta.code_challenge_methods_supported.includes("S256"));
      return desc;
    }).pipe(Effect.provide(FetchHttpClient.layer)),
  );

  // 2. Boot T3 Code's real PeerLinks + PeerMcpClient + PeerThreadRelay stack on in-memory SQLite
  const localEnvId = EnvironmentId.make(NodeCrypto.randomUUID());
  const localDescriptor: ExecutionEnvironmentDescriptor = {
    ...descriptor,
    environmentId: localEnvId,
    label: "T3 Code Interop Client",
  };
  const livePeerStack = Layer.mergeAll(PeerMcpClient.layer, PeerThreadRelay.layer).pipe(
    Layer.provideMerge(PeerLinks.layer),
    Layer.provideMerge(ServerSettings.layerTest()),
    Layer.provideMerge(Sqlite.layerMemory),
    Layer.provideMerge(ServerSecretStore.layer),
    Layer.provide(FetchHttpClient.layer),
    // AAP test server listens on 127.0.0.1, so only `localhost` represents this machine.
    Layer.provide(Layer.succeed(PeerLinks.LoopbackHost, (host) => host === "localhost")),
    Layer.provideMerge(
      Layer.succeed(ServerEnvironment.ServerEnvironment, {
        getEnvironmentId: Effect.succeed(localEnvId),
        getDescriptor: Effect.succeed(localDescriptor),
      }),
    ),
    Layer.provide(ServerConfig.layerTest(process.cwd(), { prefix: "t3-aap-interop-" })),
    Layer.provide(Logger.layer([])),
    Layer.provideMerge(Layer.mergeAll(NodeServices.layer, EffectNodeCrypto.layer)),
    Layer.fresh,
  );

  const targetThreadId = ThreadId.make(input.threadId);
  const limits = { runtimeMode: "full-access" as const, interactionMode: "plan" as const };

  return await Effect.runPromise(
    Effect.gen(function* () {
      const links = yield* PeerLinks.PeerLinks;
      const peerMcp = yield* PeerMcpClient.PeerMcpClient;
      const peerRelay = yield* PeerThreadRelay.PeerThreadRelay;

      // 3. Invalid pairing code decodes AAP AuthMcpApprovalError as pairing_rejected (not incompatible)
      const rejectedPair = yield* links
        .link({
          url: origin,
          access: input.access,
          pairingCode: "READ-INVALIDCODE1",
        })
        .pipe(Effect.flip);
      NodeAssert.equal(rejectedPair.reason, "pairing_rejected");

      // 4. Real PeerLinks.link completes register -> decision -> PKCE S256 token -> SQLite + secret store
      const linked = yield* links.link({
        url: origin,
        access: input.access,
        pairingCode: input.pairingCode,
      });
      NodeAssert.equal(linked.environmentId, descriptor.environmentId);

      // 5. Real PeerLinks.list probes AAP and reports status "reachable"
      const listedLinks = yield* links.list;
      NodeAssert.equal(listedLinks.length, 1);
      NodeAssert.equal(listedLinks[0]!.environmentId, descriptor.environmentId);
      NodeAssert.equal(listedLinks[0]!.status, "reachable");

      // Resolve once to capture issued token for raw hash computation and post-unlink 401 verification
      const resolved = yield* links.resolve(linked.environmentId);
      NodeAssert.ok(resolved.token.startsWith("tpk_"));

      // 6. Real PeerMcpClient calls all 7 native T3 read-only tools + aap_list_sessions + refusals
      const caps = yield* peerMcp.call({
        environmentId: linked.environmentId,
        tool: "orchestrator_capabilities",
        arguments: {},
        limits,
        success: OrchestratorMcpCapabilitiesResult,
      });
      NodeAssert.equal(caps.providers.length, 0);
      NodeAssert.equal(caps.features.incrementalThreadRead, true);
      NodeAssert.equal(caps.features.threadManagement, false);

      const projectList = yield* peerMcp.call({
        environmentId: linked.environmentId,
        tool: "t3_project_list",
        arguments: { limit: 20 },
        limits,
        success: ProjectListSchema,
      });
      NodeAssert.equal(projectList.projects.length, 1);
      const boundProject = projectList.projects[0]!;

      const readProject = yield* peerMcp.call({
        environmentId: linked.environmentId,
        tool: "t3_project_read",
        arguments: { projectId: boundProject.id },
        limits,
        success: Project,
      });
      NodeAssert.equal(readProject.id, boundProject.id);

      const threadList = yield* peerMcp.call({
        environmentId: linked.environmentId,
        tool: "t3_thread_list",
        arguments: { projectId: boundProject.id, limit: 20 },
        limits,
        success: OrchestratorMcpThreadListResult,
      });
      NodeAssert.ok(
        threadList.threads.some((t) => t.threadId === input.threadId),
        `expected thread ${input.threadId} in t3_thread_list`,
      );

      const threadReadNewest = yield* peerMcp.call({
        environmentId: linked.environmentId,
        tool: "t3_thread_read",
        arguments: {
          threadId: input.threadId,
          beforePosition: Number.MAX_SAFE_INTEGER,
          limit: 10,
        },
        limits,
        success: OrchestratorMcpThreadReadResult,
      });
      NodeAssert.equal(threadReadNewest.thread.threadId, input.threadId);
      NodeAssert.ok(threadReadNewest.items.length >= 1);

      yield* peerMcp.call({
        environmentId: linked.environmentId,
        tool: "t3_thread_read",
        arguments: {
          threadId: input.threadId,
          beforePosition: Number.MAX_SAFE_INTEGER,
          limit: 10,
        },
        limits,
        success: OrchestratorMcpThreadReadPage,
      });

      const threadReadActivity = yield* peerMcp.call({
        environmentId: linked.environmentId,
        tool: "t3_thread_read",
        arguments: {
          threadId: input.threadId,
          afterPosition: -1,
          view: "activity",
          limit: 20,
        },
        limits,
        success: OrchestratorMcpThreadReadResult,
      });
      NodeAssert.ok(threadReadActivity.items.length >= 1);

      const sliceTargetId = threadReadActivity.items[0]!.itemId;
      const threadReadSlice = yield* peerMcp.call({
        environmentId: linked.environmentId,
        tool: "t3_thread_read",
        arguments: {
          threadId: input.threadId,
          itemId: sliceTargetId,
          textOffset: 0,
          maxCharsPerItem: 5,
        },
        limits,
        success: OrchestratorMcpThreadReadResult,
      });
      NodeAssert.equal(threadReadSlice.items.length, 1);

      const titleQuery = threadReadNewest.thread.title.slice(0, 8).trim() || "Session";
      const threadSearch = yield* peerMcp.call({
        environmentId: linked.environmentId,
        tool: "t3_thread_search",
        arguments: { query: titleQuery, projectId: boundProject.id, limit: 10 },
        limits,
        success: ThreadSearchSchema,
      });
      NodeAssert.ok(
        threadSearch.matches.some((m) => m.threadId === input.threadId),
        `expected thread ${input.threadId} in t3_thread_search`,
      );

      const threadWait = yield* peerMcp.call({
        environmentId: linked.environmentId,
        tool: "t3_thread_wait",
        arguments: { threadId: input.threadId },
        limits,
        success: OrchestratorMcpThreadWaitResult,
      });
      NodeAssert.equal(threadWait.threadId, input.threadId);

      yield* peerMcp.call({
        environmentId: linked.environmentId,
        tool: "aap_list_sessions",
        arguments: { limit: 10 },
        limits,
        success: Schema.Unknown,
      });

      const missingErr = yield* peerMcp
        .call({
          environmentId: linked.environmentId,
          tool: "t3_thread_read",
          arguments: { threadId: NodeCrypto.randomUUID() },
          limits,
          success: OrchestratorMcpThreadReadResult,
        })
        .pipe(Effect.flip);
      NodeAssert.equal(missingErr.code, "thread_not_found");

      const refusedSend = yield* peerMcp
        .call({
          environmentId: linked.environmentId,
          tool: "t3_thread_send",
          arguments: { threadId: input.threadId, message: "blocked" },
          limits,
          success: Schema.Unknown,
        })
        .pipe(Effect.flip);
      NodeAssert.equal(refusedSend.code, "capability_denied");

      // 7. Real PeerThreadRelay subscribe (snapshot + ifSnapshotMatches -> synchronized), historyPage, item
      const snapRaw = yield* Effect.promise(() =>
        readFirstSseDataFrame(
          `${origin}${PEER_LINK_THREAD_STREAM_ROUTE}?thread=${encodeURIComponent(input.threadId)}`,
          resolved.token,
        ),
      );
      const snapHash = linkedSnapshotHash(snapRaw);

      const relayedSnap = yield* peerRelay
        .subscribe({ environmentId: linked.environmentId, threadId: targetThreadId })
        .pipe(Stream.runHead);
      NodeAssert.ok(Option.isSome(relayedSnap));
      NodeAssert.equal(relayedSnap.value.kind, "snapshot");
      const firstItemId = relayedSnap.value.projection.turnItems[0]?.id;
      NodeAssert.ok(firstItemId, "expected at least one turn item");

      const relayedSync = yield* peerRelay
        .subscribe({
          environmentId: linked.environmentId,
          threadId: targetThreadId,
          ifSnapshotMatches: snapHash,
        })
        .pipe(Stream.runHead);
      NodeAssert.ok(Option.isSome(relayedSync));
      NodeAssert.equal(relayedSync.value.kind, "synchronized");

      const relayedHistory = yield* peerRelay.historyPage({
        environmentId: linked.environmentId,
        threadId: targetThreadId,
        cursor: input.historyCursor,
      });
      NodeAssert.ok(relayedHistory.items.length >= 1);

      const relayedItem = yield* peerRelay.item({
        environmentId: linked.environmentId,
        threadId: targetThreadId,
        itemId: TurnItemId.make(firstItemId),
      });
      NodeAssert.ok(relayedItem.item !== null);

      // 8. Real PeerLinks.unlink calls AAP RFC 7009 /oauth/mcp/revoke and removes local state
      const unlinked = yield* links.unlink(linked.environmentId);
      NodeAssert.equal(unlinked.removed, true);
      NodeAssert.equal(unlinked.endedThere, true);
      NodeAssert.equal((yield* links.list).length, 0);

      // Revoked token is immediately rejected by AAP with HTTP 401
      const afterRevokeStatus = yield* Effect.promise(async () => {
        const resp = await fetch(`${origin}/mcp`, {
          method: "POST",
          headers: {
            authorization: `Bearer ${resolved.token}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({ jsonrpc: "2.0", id: 2, method: "tools/list" }),
        });
        return resp.status;
      });
      NodeAssert.equal(afterRevokeStatus, 401);

      // Unlinked relay read returns typed unknown_link
      const afterUnlinkErr = yield* peerRelay
        .item({
          environmentId: linked.environmentId,
          threadId: targetThreadId,
          itemId: TurnItemId.make(firstItemId),
        })
        .pipe(Effect.flip);
      NodeAssert.equal(afterUnlinkErr.reason, "unknown_link");

      return {
        environmentId: linked.environmentId,
        turnItemCount: relayedSnap.value.projection.turnItems.length,
      };
    }).pipe(Effect.provide(livePeerStack)),
  );
}

// Allow direct CLI invocation from cross-language E2E tests.
if (
  process.env.AAP_LIVE_PEER_URL &&
  process.env.AAP_LIVE_PAIRING_CODE &&
  process.env.AAP_LIVE_THREAD_ID
) {
  const out = await runAapPeerLinkInterop({
    baseUrl: process.env.AAP_LIVE_PEER_URL,
    pairingCode: process.env.AAP_LIVE_PAIRING_CODE,
    access: (process.env.AAP_LIVE_ACCESS as AuthMcpClientAccess | undefined) ?? "read-only",
    threadId: process.env.AAP_LIVE_THREAD_ID,
    historyCursor: process.env.AAP_LIVE_HISTORY_CURSOR ?? "before:2",
  });
  console.log(JSON.stringify(out));
}
