// oxlint-disable effecttsgo/node-builtin-import -- standalone sync client uses Node crypto, fs, and http/https mTLS without Effect HTTP deps.
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs";
import * as NodeHttp from "node:http";
import * as NodeHttps from "node:https";
import * as NodePath from "node:path";

export const MAX_AAP_BATCH_ITEMS = 100;
export const MAX_AAP_BATCH_BYTES = 512 * 1024;
export const MAX_AAP_ITEM_BYTES = 64 * 1024;
export const MAX_AAP_TEXT_BYTES = 64 * 1024;
export const MAX_AAP_TITLE_BYTES = 512;
export const MAX_AAP_MESSAGES_PER_TURN = 64;
export const MAX_AAP_REDACT_ENV_KEYS = 64;
export const MIN_AAP_CUSTOM_SECRET_BYTES = 6;

// Must match tools/aap-t3-sync.py so sidecar and native fork share deterministic IDs.
const NAMESPACE_T3_BYTES = Buffer.from("7f3f9a8c4b5a4b029a1d2b7e6d1c4f90", "hex");

export type AapHistorySyncMode = "full_encrypted" | "transcript_only" | "metadata_only";

export interface AapSyncConfig {
  readonly enabled: boolean;
  readonly apiUrl: string;
  readonly orgId: string;
  readonly projectId: string;
  readonly deviceId: string;
  readonly token: string;
  readonly origin: string;
  readonly spkiHeader: string | undefined;
  readonly clientCertPemPath: string | undefined;
  readonly serverCaPemPath: string | undefined;
  readonly syncMode: AapHistorySyncMode;
  readonly stateFile: string;
  readonly debounceMs: number;
  readonly redactSecretValues?: ReadonlyArray<string>;
}

export interface AapSyncSnapshotMessage {
  readonly id: string;
  readonly runId: string | null;
  readonly role: string;
  readonly text: string;
  readonly createdAt: string;
}

export interface AapSyncSnapshotRun {
  readonly id: string;
  readonly ordinal: number;
  readonly provider: string;
  readonly model: string;
  readonly status: string;
  readonly requestedAt: string;
  readonly completedAt: string | null;
}

export interface AapSyncSnapshotItem {
  readonly id: string;
  readonly runId: string | null;
  readonly ordinal: number;
  readonly type: string;
  readonly updatedAt: string;
  readonly payloadJson: string;
}

export interface AapSyncSnapshotSubagent {
  readonly id: string;
  readonly threadId: string;
  readonly childThreadId: string | null;
}

export interface AapSyncThreadSnapshot {
  readonly approvalProject?: string;
  readonly threadId: string;
  readonly title: string;
  readonly provider: string;
  readonly model: string;
  readonly runtimeMode: string;
  readonly branch: string | null;
  readonly isWorktree: boolean;
  readonly parentThreadId: string | null;
  readonly delegationId: string | null;
  readonly deleted: boolean;
  readonly runs: ReadonlyArray<AapSyncSnapshotRun>;
  readonly messages: ReadonlyArray<AapSyncSnapshotMessage>;
  readonly items: ReadonlyArray<AapSyncSnapshotItem>;
}

export interface AapSyncBatch {
  readonly batch_id: string;
  readonly client_kind: "t3code";
  readonly external_session_id: string;
  readonly agent_id: string;
  readonly provider: string;
  readonly model: string;
  readonly title: string | null;
  readonly credential_source: "local_byos";
  readonly workspace_ref: {
    readonly branch?: string;
    readonly is_worktree: boolean;
  } | null;
  readonly parent_external_session_id: string | null;
  readonly delegation_id: string | null;
  readonly delegated_runtime_mode: string | null;
  readonly requested_sync_mode: AapHistorySyncMode;
  readonly sync_epoch: number;
  readonly closed: boolean;
  readonly turns: ReadonlyArray<{
    readonly client_turn_id: string;
    readonly ordinal: number;
    readonly status: string;
    readonly source_origin: "local_ui" | "delegated" | "remote_web";
    readonly sync_revision: number;
    readonly started_at: string;
    readonly finished_at: string | null;
    readonly prompt: string;
    readonly messages: ReadonlyArray<string>;
    readonly truncated: boolean;
  }>;
  readonly items: ReadonlyArray<{
    readonly client_turn_id: string;
    readonly client_seq: number;
    readonly item_kind: string;
    readonly call_ref: string;
    readonly content_json: string;
    readonly content_sha256: string;
    readonly redacted: boolean;
    readonly truncated: boolean;
    readonly occurred_at: string;
  }>;
}

export interface AapSyncStateData {
  sync_epoch: number;
  acked_seqs: Record<string, number>;
  tombstones: string[];
}

export function deterministicUuidV5(tag: string): string {
  const hash = NodeCrypto.createHash("sha1")
    .update(NAMESPACE_T3_BYTES)
    .update(Buffer.from(tag, "utf8"))
    .digest();
  const bytes = Buffer.from(hash.subarray(0, 16));
  bytes[6] = (bytes[6]! & 0x0f) | 0x50;
  bytes[8] = (bytes[8]! & 0x3f) | 0x80;
  const hex = bytes.toString("hex");
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20, 32)}`;
}

const PEM_PRIVATE_RE =
  /-----BEGIN [^-]*PRIVATE KEY-----[\s\S]*?(?:-----END [^-]*PRIVATE KEY-----|$)/g;
const KV_SECRET_RE =
  /(Bearer |Basic |foundation_session=|API_KEY=|AWS_SECRET_ACCESS_KEY=|PASSWORD=|SECRET_KEY=|ACCESS_TOKEN=|AAP_LOCAL_HOST_TOKEN=|AAP_SYNC_TOKEN=|AAP_BRIDGE_TOKEN=|GITHUB_TOKEN=|GH_TOKEN=)([A-Za-z0-9\-_.+/=]+)/gi;
const TOKEN_PREFIX_RE =
  /(?<![A-Za-z0-9])(?:sk-[A-Za-z0-9\-_.+/=]{16,}|ghp_[A-Za-z0-9\-_.+/=]{20,}|gho_[A-Za-z0-9\-_.+/=]{20,}|github_pat_[A-Za-z0-9\-_.+/=]{20,}|ctx_[A-Za-z0-9\-_.+/=]{16,}|aao_[A-Za-z0-9\-_.+/=]{16,}|rtm_[A-Za-z0-9\-_.+/=]{16,}|lmcp_[A-Za-z0-9\-_.+/=]{16,}|tpk_[A-Za-z0-9\-_.+/=]{16,}|xoxb-[A-Za-z0-9\-_.+/=]{16,}|xoxp-[A-Za-z0-9\-_.+/=]{16,}|AKIA[A-Za-z0-9\-_.+/=]{16,}|AIza[A-Za-z0-9\-_.+/=]{20,})/g;

export function redactSensitiveText(
  raw: string,
  extraSecrets: ReadonlyArray<string> = [],
): { text: string; redacted: boolean } {
  let redacted = false;
  let text = raw.replace(PEM_PRIVATE_RE, () => {
    redacted = true;
    return "[REDACTED_PRIVATE_KEY]";
  });
  text = text.replace(KV_SECRET_RE, (_m, prefix: string, value: string) => {
    if (value === "[REDACTED]") return `${prefix}${value}`;
    redacted = true;
    return `${prefix}[REDACTED]`;
  });
  text = text.replace(TOKEN_PREFIX_RE, () => {
    redacted = true;
    return "[REDACTED]";
  });
  for (const secret of extraSecrets) {
    if (secret.length >= MIN_AAP_CUSTOM_SECRET_BYTES && text.includes(secret)) {
      text = text.replaceAll(secret, "[REDACTED]");
      redacted = true;
    }
  }
  return { text, redacted };
}

export function truncateUtf8(text: string, maxBytes: number): { text: string; truncated: boolean } {
  const buf = Buffer.from(text, "utf8");
  if (buf.byteLength <= maxBytes) return { text, truncated: false };
  let end = maxBytes;
  while (end > 0 && (buf[end]! & 0xc0) === 0x80) {
    end -= 1;
  }
  return { text: buf.subarray(0, end).toString("utf8"), truncated: true };
}

export function computeItemSha256(
  itemKind: string,
  callRef: string | null,
  contentJson: string,
): string {
  const hasher = NodeCrypto.createHash("sha256");
  hasher.update(itemKind, "utf8");
  hasher.update("\0", "utf8");
  if (callRef) hasher.update(callRef, "utf8");
  hasher.update("\0", "utf8");
  hasher.update(contentJson, "utf8");
  return hasher.digest("hex");
}

export function mapTurnStatus(raw: string): string {
  const lowered = raw.trim().toLowerCase();
  if (["running", "active", "streaming", "queued", "pending", "waiting"].includes(lowered)) {
    return "running";
  }
  if (["completed", "succeeded", "done", "ok"].includes(lowered)) return "completed";
  if (["cancelled", "canceled", "stopped", "aborted"].includes(lowered)) return "stopped";
  if (lowered === "interrupted") return "interrupted";
  return "failed";
}

export function mapItemKind(raw: string): string {
  const lowered = raw.trim().toLowerCase();
  if (lowered.includes("command") || lowered.includes("terminal") || lowered.includes("shell")) {
    return "command";
  }
  if (
    lowered.includes("file") ||
    lowered.includes("diff") ||
    lowered.includes("edit") ||
    lowered.includes("patch")
  ) {
    return "file_change";
  }
  if (
    lowered.includes("approval") ||
    lowered.includes("permission") ||
    lowered.includes("request")
  ) {
    return "approval";
  }
  if (lowered.includes("subagent") || lowered.includes("delegat")) return "delegation";
  if (lowered.includes("plan")) return "plan";
  if (lowered.includes("error") || lowered.includes("fail")) return "error";
  if (lowered.includes("usage") || lowered.includes("token") || lowered.includes("cost")) {
    return "usage";
  }
  if (lowered.includes("result") || lowered.includes("output")) return "tool_result";
  return "tool_call";
}

export function mapRuntimeMode(raw: string): string | null {
  const lowered = raw.trim().toLowerCase().replaceAll("-", "_");
  if (lowered === "supervised" || lowered === "approval_required") return "supervised";
  if (lowered === "auto_accept_edits") return "auto_accept_edits";
  if (lowered === "auto") return "auto";
  if (lowered === "full_access") return "full_access";
  return null;
}

function hasInvalidUrlChar(value: string): boolean {
  for (let i = 0; i < value.length; i += 1) {
    const code = value.charCodeAt(i);
    if (code <= 0x20 || code === 0x7f || code === 0x3f || code === 0x23) return true;
  }
  return /\s/.test(value);
}

function isValidBaseUrl(raw: string): boolean {
  const cleaned = raw.trim().replace(/\/+$/, "");
  if (!cleaned || hasInvalidUrlChar(cleaned)) return false;
  try {
    const parsed = new URL(cleaned);
    return (
      (parsed.protocol === "http:" || parsed.protocol === "https:") &&
      Boolean(parsed.host) &&
      !parsed.username &&
      !parsed.password
    );
  } catch {
    return false;
  }
}

const SPKI_HEX_RE = /^[0-9a-f]{64}$/i;
const ENV_KEY_RE = /^[A-Za-z_][A-Za-z0-9_]{0,127}$/;

function parseExtraRedactSecrets(
  rawKeys: string | undefined,
  env: Readonly<Record<string, string | undefined>>,
  token: string,
): string[] | null {
  const keys = new Set<string>();
  if (rawKeys) {
    for (const part of rawKeys.split(",")) {
      const key = part.trim();
      if (!key) continue;
      if (!ENV_KEY_RE.test(key)) return null;
      keys.add(key);
      if (keys.size > MAX_AAP_REDACT_ENV_KEYS) return null;
    }
  }
  const values = new Set<string>();
  if (token.length >= MIN_AAP_CUSTOM_SECRET_BYTES) values.add(token);
  for (const key of keys) {
    const val = (env[key] ?? "").trim();
    if (val.length >= MIN_AAP_CUSTOM_SECRET_BYTES) values.add(val);
  }
  return [...values].toSorted((a, b) => b.length - a.length || a.localeCompare(b));
}

function stripAsciiControl(raw: string): string {
  let out = "";
  for (let i = 0; i < raw.length; i += 1) {
    const code = raw.charCodeAt(i);
    if (code >= 0x20 && code !== 0x7f) out += raw[i]!;
  }
  return out.trim();
}

export function loadAapSyncConfigFromEnv(
  env: Readonly<Record<string, string | undefined>> = process.env,
  defaultStateFile = NodePath.join(process.env.HOME ?? ".", ".t3", "aap-sync-state.json"),
): AapSyncConfig | null {
  const enabled = (env.AAP_SYNC_ENABLED ?? "").trim().toLowerCase() === "true";
  if (!enabled) return null;
  const apiUrl = (env.AAP_SYNC_API_URL ?? env.AAP_BRIDGE_API_URL ?? "").trim();
  const orgId = (env.AAP_SYNC_ORG_ID ?? env.AAP_BRIDGE_ORG_ID ?? "").trim();
  const projectId = (env.AAP_SYNC_PROJECT_ID ?? env.AAP_BRIDGE_PROJECT_ID ?? "").trim();
  const deviceId = (env.AAP_SYNC_DEVICE_ID ?? env.AAP_BRIDGE_DEVICE_ID ?? "").trim();
  const token = (env.AAP_SYNC_TOKEN ?? env.AAP_BRIDGE_TOKEN ?? "").trim();
  const origin = (env.AAP_SYNC_ORIGIN ?? env.AAP_BRIDGE_ORIGIN ?? "http://localhost:5173").trim();
  const rawSpki = (env.AAP_SYNC_SPKI_HEADER ?? env.AAP_BRIDGE_SPKI_HEADER ?? "").trim();
  if (rawSpki && !SPKI_HEX_RE.test(rawSpki)) {
    return null;
  }
  if (
    !apiUrl ||
    !orgId ||
    !projectId ||
    !deviceId ||
    !token ||
    !isValidBaseUrl(apiUrl) ||
    !isValidBaseUrl(origin)
  ) {
    return null;
  }
  const redactSecretValues = parseExtraRedactSecrets(env.AAP_SYNC_REDACT_ENV_KEYS, env, token);
  if (redactSecretValues === null) {
    return null;
  }
  const rawMode = (env.AAP_SYNC_MODE ?? "full_encrypted").trim();
  const syncMode: AapHistorySyncMode =
    rawMode === "transcript_only" || rawMode === "metadata_only" ? rawMode : "full_encrypted";
  return {
    enabled: true,
    apiUrl,
    orgId,
    projectId,
    deviceId,
    token,
    origin,
    spkiHeader: rawSpki ? rawSpki.toLowerCase() : undefined,
    clientCertPemPath: env.AAP_SYNC_CLIENT_CERT_PEM ?? env.AAP_BRIDGE_CLIENT_CERT_PEM,
    serverCaPemPath: env.AAP_SYNC_SERVER_CA_PEM ?? env.AAP_BRIDGE_SERVER_CA_PEM,
    syncMode,
    stateFile: (env.AAP_SYNC_STATE_FILE ?? defaultStateFile).trim(),
    debounceMs: Math.max(50, Math.min(30_000, Number(env.AAP_SYNC_DEBOUNCE_MS ?? 500) || 500)),
    redactSecretValues,
  };
}

export class AapSyncStateStore {
  readonly #path: string;
  syncEpoch = 1;
  ackedSeqs: Record<string, number> = {};
  tombstones = new Set<string>();

  constructor(path: string) {
    this.#path = path;
    this.#load();
  }

  #load(): void {
    if (!NodeFS.existsSync(this.#path)) return;
    try {
      const parsed = JSON.parse(
        NodeFS.readFileSync(this.#path, "utf8"),
      ) as Partial<AapSyncStateData>;
      if (typeof parsed.sync_epoch === "number" && parsed.sync_epoch >= 1) {
        this.syncEpoch = Math.floor(parsed.sync_epoch);
      }
      if (parsed.acked_seqs && typeof parsed.acked_seqs === "object") {
        for (const [k, v] of Object.entries(parsed.acked_seqs)) {
          if (typeof v === "number" && Number.isFinite(v)) this.ackedSeqs[k] = v;
        }
      }
      if (Array.isArray(parsed.tombstones)) {
        for (const id of parsed.tombstones) {
          if (typeof id === "string" && id.length > 0) this.tombstones.add(id);
        }
      }
    } catch {
      // Keep clean default state if file is unreadable; server remains idempotent.
    }
  }

  save(): void {
    const dir = NodePath.dirname(this.#path);
    NodeFS.mkdirSync(dir, { recursive: true, mode: 0o700 });
    try {
      NodeFS.chmodSync(dir, 0o700);
    } catch {
      // Ignore platforms that do not support POSIX chmod semantics.
    }
    const tmp = `${this.#path}.tmp`;
    const body = JSON.stringify(
      {
        sync_epoch: this.syncEpoch,
        acked_seqs: this.ackedSeqs,
        tombstones: [...this.tombstones].toSorted(),
      },
      null,
      2,
    );
    NodeFS.writeFileSync(tmp, body, { encoding: "utf8", mode: 0o600 });
    NodeFS.renameSync(tmp, this.#path);
  }
}

export function buildAapSyncBatches(
  snapshot: AapSyncThreadSnapshot,
  syncEpoch: number,
  ackedSeq: number,
  requestedSyncMode: AapHistorySyncMode,
  extraSecrets: ReadonlyArray<string> = [],
): AapSyncBatch[] {
  const messagesByRun = new Map<string, AapSyncSnapshotMessage[]>();
  for (const msg of snapshot.messages) {
    if (!msg.runId) continue;
    const list = messagesByRun.get(msg.runId) ?? [];
    list.push(msg);
    messagesByRun.set(msg.runId, list);
  }

  const runOrdinalById = new Map<string, number>();
  const turns: AapSyncBatch["turns"][number][] = [];
  for (let i = 0; i < snapshot.runs.length; i += 1) {
    const run = snapshot.runs[i]!;
    const ordinal = run.ordinal > 0 ? run.ordinal : i + 1;
    runOrdinalById.set(run.id, ordinal);
    const msgs = messagesByRun.get(run.id) ?? [];
    const promptParts: string[] = [];
    const assistantMsgs: string[] = [];
    let truncated = false;
    for (const m of msgs) {
      const r = redactSensitiveText(m.text, extraSecrets);
      const b = truncateUtf8(r.text, MAX_AAP_TEXT_BYTES);
      truncated ||= b.truncated;
      if (m.role.toLowerCase() === "user") {
        promptParts.push(b.text);
      } else if (assistantMsgs.length < MAX_AAP_MESSAGES_PER_TURN) {
        assistantMsgs.push(b.text);
      } else {
        truncated = true;
      }
    }
    const promptBound = truncateUtf8(promptParts.join("\n\n"), MAX_AAP_TEXT_BYTES);
    truncated ||= promptBound.truncated;
    const mappedStatus = mapTurnStatus(run.status);
    turns.push({
      client_turn_id: deterministicUuidV5(`t3code:run:${run.id}`),
      ordinal,
      status: mappedStatus,
      source_origin: msgs.some((m) => m.role === "user" && m.id.startsWith("aap-command:"))
        ? "remote_web"
        : snapshot.parentThreadId
          ? "delegated"
          : "local_ui",
      sync_revision: mappedStatus === "running" ? 1 : 2,
      started_at: run.requestedAt,
      finished_at: run.completedAt,
      prompt: promptBound.text,
      messages: assistantMsgs,
      truncated,
    });
  }

  const pendingItems: AapSyncBatch["items"][number][] = [];
  for (let i = 0; i < snapshot.items.length; i += 1) {
    const item = snapshot.items[i]!;
    if (!item.runId) continue;
    const runOrd = runOrdinalById.get(item.runId);
    if (runOrd === undefined) continue;
    const itemOrd = item.ordinal > 0 ? item.ordinal : i + 1;
    const clientSeq = runOrd * 100_000 + itemOrd;
    if (clientSeq <= ackedSeq) continue;
    const kind = mapItemKind(item.type);
    const r = redactSensitiveText(item.payloadJson, extraSecrets);
    const b = truncateUtf8(r.text, MAX_AAP_ITEM_BYTES);
    const callRef = item.id.slice(0, 128);
    pendingItems.push({
      client_turn_id: deterministicUuidV5(`t3code:run:${item.runId}`),
      client_seq: clientSeq,
      item_kind: kind,
      call_ref: callRef,
      content_json: b.text,
      content_sha256: computeItemSha256(kind, callRef, b.text),
      redacted: r.redacted,
      truncated: b.truncated,
      occurred_at: item.updatedAt,
    });
  }
  pendingItems.sort((a, b) => a.client_seq - b.client_seq);

  const titleClean = truncateUtf8(
    redactSensitiveText(snapshot.title, extraSecrets).text,
    MAX_AAP_TITLE_BYTES,
  ).text;
  const cleanBranch = snapshot.branch ? stripAsciiControl(snapshot.branch).slice(0, 200) : "";
  const base = {
    client_kind: "t3code" as const,
    external_session_id: snapshot.threadId.slice(0, 200),
    agent_id: (snapshot.provider || "t3code").slice(0, 64),
    provider: (snapshot.provider || "unknown").slice(0, 64),
    model: (snapshot.model || "default").slice(0, 128),
    title: titleClean || null,
    credential_source: "local_byos" as const,
    workspace_ref:
      cleanBranch || snapshot.isWorktree
        ? {
            ...(cleanBranch ? { branch: cleanBranch } : {}),
            is_worktree: snapshot.isWorktree,
          }
        : null,
    parent_external_session_id: snapshot.parentThreadId,
    delegation_id: snapshot.delegationId,
    delegated_runtime_mode: mapRuntimeMode(snapshot.runtimeMode),
    requested_sync_mode: requestedSyncMode,
    sync_epoch: syncEpoch,
    closed: snapshot.deleted,
  };

  const turnBytes = (t: AapSyncBatch["turns"][number]): number => {
    let n = Buffer.byteLength(t.prompt, "utf8");
    for (const m of t.messages) n += Buffer.byteLength(m, "utf8");
    return n;
  };
  const turnChunks: Array<{ turns: AapSyncBatch["turns"][number][]; bytes: number }> = [];
  let tIdx = 0;
  while (tIdx < turns.length) {
    const chunkTurns: AapSyncBatch["turns"][number][] = [];
    let chunkBytes = 0;
    while (tIdx < turns.length && chunkTurns.length < MAX_AAP_BATCH_ITEMS) {
      const cand = turns[tIdx]!;
      const candBytes = turnBytes(cand);
      if (chunkTurns.length > 0 && chunkBytes + candBytes > MAX_AAP_BATCH_BYTES) break;
      chunkTurns.push(cand);
      chunkBytes += candBytes;
      tIdx += 1;
    }
    turnChunks.push({ turns: chunkTurns, bytes: chunkBytes });
  }

  if (pendingItems.length === 0) {
    if (turnChunks.length === 0) {
      if (!titleClean && !snapshot.deleted) return [];
      return [
        {
          batch_id: NodeCrypto.randomUUID(),
          ...base,
          turns: [],
          items: [],
        },
      ];
    }
    return turnChunks.map((tc) => ({
      batch_id: NodeCrypto.randomUUID(),
      ...base,
      turns: tc.turns,
      items: [],
    }));
  }

  const batches: AapSyncBatch[] = [];
  for (let i = 0; i < turnChunks.length - 1; i += 1) {
    batches.push({
      batch_id: NodeCrypto.randomUUID(),
      ...base,
      turns: turnChunks[i]!.turns,
      items: [],
    });
  }
  const lastTurnChunk =
    turnChunks.length > 0 ? turnChunks[turnChunks.length - 1]! : { turns: [], bytes: 0 };

  let idx = 0;
  let first = true;
  while (idx < pendingItems.length) {
    const chunk: AapSyncBatch["items"][number][] = [];
    const chunkTurns = first ? lastTurnChunk.turns : [];
    let chunkBytes = first ? lastTurnChunk.bytes : 0;
    while (idx < pendingItems.length && chunk.length < MAX_AAP_BATCH_ITEMS) {
      const cand = pendingItems[idx]!;
      const candBytes = Buffer.byteLength(cand.content_json, "utf8");
      if (
        (chunk.length > 0 || chunkTurns.length > 0) &&
        chunkBytes + candBytes > MAX_AAP_BATCH_BYTES
      ) {
        break;
      }
      chunk.push(cand);
      chunkBytes += candBytes;
      idx += 1;
    }
    if (chunk.length === 0 && chunkTurns.length > 0) {
      batches.push({
        batch_id: NodeCrypto.randomUUID(),
        ...base,
        turns: chunkTurns,
        items: [],
      });
      first = false;
      continue;
    }
    batches.push({
      batch_id: NodeCrypto.randomUUID(),
      ...base,
      turns: chunkTurns,
      items: chunk,
    });
    first = false;
  }
  return batches;
}

const MAX_RECEIPT_BYTES = 256 * 1024;

export async function pushAapSyncBatch(
  config: AapSyncConfig,
  batch: AapSyncBatch,
): Promise<{ status: number; body: Record<string, unknown> }> {
  const url = new URL(
    `${config.apiUrl.replace(/\/+$/, "")}/api/organizations/${encodeURIComponent(config.orgId)}/projects/${encodeURIComponent(config.projectId)}/local-agent/devices/${encodeURIComponent(config.deviceId)}/sessions/sync`,
  );
  const payload = Buffer.from(JSON.stringify(batch), "utf8");
  const isHttps = url.protocol === "https:";
  const headers: Record<string, string | number> = {
    "content-type": "application/json",
    "content-length": payload.byteLength,
    cookie: `foundation_session=${config.token}`,
    origin: config.origin,
  };
  if (config.spkiHeader) {
    headers["x-client-cert-spki-sha256"] = config.spkiHeader;
  }
  const tlsOptions: NodeHttps.RequestOptions = {};
  if (isHttps) {
    if (config.serverCaPemPath) tlsOptions.ca = NodeFS.readFileSync(config.serverCaPemPath);
    if (config.clientCertPemPath) {
      const pem = NodeFS.readFileSync(config.clientCertPemPath);
      tlsOptions.cert = pem;
      tlsOptions.key = pem;
    }
  }
  return await new Promise((resolve, reject) => {
    const mod = isHttps ? NodeHttps : NodeHttp;
    const req = mod.request(
      url,
      {
        method: "POST",
        headers,
        signal: AbortSignal.timeout(30_000),
        ...tlsOptions,
      },
      (res) => {
        const status = res.statusCode ?? 0;
        res.on("error", () => reject(new Error("AAP sync receipt interrupted")));
        if (status !== 200) {
          resolve({ status, body: {} });
          res.destroy();
          return;
        }
        let size = 0;
        const chunks: Buffer[] = [];
        const tooLarge = () => {
          reject(new Error("AAP sync receipt exceeded byte limit"));
          res.destroy();
        };
        if (Number(res.headers["content-length"]) > MAX_RECEIPT_BYTES) {
          tooLarge();
          return;
        }
        res.on("data", (chunk: Buffer) => {
          size += chunk.byteLength;
          if (size > MAX_RECEIPT_BYTES) {
            tooLarge();
            return;
          }
          chunks.push(chunk);
        });
        res.on("end", () => {
          try {
            const body = JSON.parse(Buffer.concat(chunks).toString("utf8")) as Record<
              string,
              unknown
            >;
            const seq = body?.server_acked_seq;
            if (
              typeof seq === "number" &&
              Number.isSafeInteger(seq) &&
              seq >= 0 &&
              (body.batch_id === undefined || body.batch_id === batch.batch_id)
            ) {
              resolve({ status, body });
              return;
            }
          } catch {
            // A malformed response may contain private content. Never echo it.
          }
          reject(new Error("Invalid AAP sync receipt"));
        });
      },
    );
    req.on("error", reject);
    req.write(payload);
    req.end();
  });
}

interface LiveObserver {
  grant(
    thread: string,
    run: string | null,
    receipt?: Record<string, unknown>,
    snapshot?: AapSyncThreadSnapshot,
  ): void;
  stop(): void;
}

export class AapHistorySyncScheduler {
  readonly #live: LiveObserver | undefined;
  readonly #config: AapSyncConfig;
  readonly #state: AapSyncStateStore;
  readonly #loadSnapshot: (threadId: string) => Promise<AapSyncThreadSnapshot | null>;
  readonly #pending = new Set<string>();
  readonly #retryAttempts = new Map<string, number>();
  #timer: ReturnType<typeof setTimeout> | null = null;
  #flushing = false;
  #halted = false;
  #onWarn: (msg: string) => void;

  constructor(
    config: AapSyncConfig,
    loadSnapshot: (threadId: string) => Promise<AapSyncThreadSnapshot | null>,
    onWarn: (msg: string) => void = () => {},
    live?: LiveObserver,
  ) {
    this.#config = config;
    this.#state = new AapSyncStateStore(config.stateFile);
    this.#loadSnapshot = loadSnapshot;
    this.#onWarn = onWarn;
    this.#live = live;
  }

  get halted(): boolean {
    return this.#halted;
  }

  #schedule(delayMs: number): void {
    if (this.#halted || this.#timer !== null) return;
    this.#timer = setTimeout(() => {
      this.#timer = null;
      void this.flush();
    }, delayMs);
    this.#timer.unref?.();
  }

  dispose(): void {
    this.#live?.stop();
    this.#halted = true;
    this.#pending.clear();
    if (this.#timer !== null) {
      clearTimeout(this.#timer);
      this.#timer = null;
    }
  }

  enqueue(threadId: string): void {
    if (!threadId || this.#halted || this.#state.tombstones.has(threadId)) return;
    this.#pending.add(threadId);
    this.#schedule(this.#config.debounceMs);
  }

  async flush(): Promise<void> {
    if (this.#timer !== null) {
      clearTimeout(this.#timer);
      this.#timer = null;
    }
    if (this.#halted || this.#flushing) return;
    this.#flushing = true;
    const retryAfterFlush = new Set<string>();
    let maxBackoffMs = 0;
    try {
      while (this.#pending.size > 0 && !this.#halted) {
        const batchThreads = [...this.#pending];
        this.#pending.clear();
        for (const threadId of batchThreads) {
          if (this.#halted || this.#state.tombstones.has(threadId)) continue;
          const snapshot = await this.#loadSnapshot(threadId);
          if (!snapshot || snapshot.deleted) this.#live?.grant(threadId, null);
          if (!snapshot || this.#halted) continue;
          const acked = this.#state.ackedSeqs[threadId] ?? 0;
          const batches = buildAapSyncBatches(
            snapshot,
            this.#state.syncEpoch,
            acked,
            this.#config.syncMode,
            this.#config.redactSecretValues ?? [],
          );
          let threadSucceeded = true;
          let receipt: Record<string, unknown> | undefined;
          for (const batch of batches) {
            let res: { status: number; body: Record<string, unknown> };
            try {
              res = await pushAapSyncBatch(this.#config, batch);
            } catch (error) {
              threadSucceeded = false;
              const attempts = (this.#retryAttempts.get(threadId) ?? 0) + 1;
              this.#retryAttempts.set(threadId, attempts);
              maxBackoffMs = Math.max(
                maxBackoffMs,
                Math.min(60_000, this.#config.debounceMs * 2 ** Math.min(attempts, 10)),
              );
              retryAfterFlush.add(threadId);
              this.#onWarn(
                `AAP sync network error (attempt ${attempts}): ${error instanceof Error ? error.message : String(error)}`,
              );
              break;
            }
            if (this.#halted) return;
            if (res.status === 200) {
              receipt = res.body;
              const serverAcked = res.body.server_acked_seq;
              if (typeof serverAcked === "number") {
                this.#state.ackedSeqs[threadId] = Math.max(
                  this.#state.ackedSeqs[threadId] ?? 0,
                  serverAcked,
                );
                this.#state.save();
              }
            } else if (res.status === 410) {
              threadSucceeded = false;
              this.#live?.grant(threadId, null);
              this.#state.tombstones.add(threadId);
              this.#retryAttempts.delete(threadId);
              this.#state.save();
              break;
            } else if (res.status === 401 || res.status === 403 || res.status === 404) {
              this.dispose();
              this.#onWarn(`AAP sync halted fail-closed on HTTP ${res.status}`);
              return;
            } else if (res.status === 408 || res.status === 429 || res.status >= 500) {
              threadSucceeded = false;
              const attempts = (this.#retryAttempts.get(threadId) ?? 0) + 1;
              this.#retryAttempts.set(threadId, attempts);
              maxBackoffMs = Math.max(
                maxBackoffMs,
                Math.min(60_000, this.#config.debounceMs * 2 ** Math.min(attempts, 10)),
              );
              retryAfterFlush.add(threadId);
              this.#onWarn(
                `AAP sync transient HTTP ${res.status} (attempt ${attempts}); backing off`,
              );
              break;
            } else {
              // 400/409/422 indicate a payload, hash, or sync_epoch mismatch; do not hot-loop.
              threadSucceeded = false;
              this.#retryAttempts.delete(threadId);
              this.#onWarn(
                `AAP sync rejected HTTP ${res.status} for thread ${threadId}; skipping until next change`,
              );
              break;
            }
          }
          if (this.#live) {
            const active =
              threadSucceeded && !snapshot.deleted
                ? snapshot.runs.findLast((r) => mapTurnStatus(r.status) === "running")
                : undefined;
            this.#live.grant(threadId, active?.id ?? null, receipt, snapshot);
          }
          if (threadSucceeded) {
            this.#retryAttempts.delete(threadId);
          }
        }
      }
    } catch (error) {
      this.#onWarn(`AAP sync error: ${error instanceof Error ? error.message : String(error)}`);
    } finally {
      this.#flushing = false;
      if (!this.#halted && retryAfterFlush.size > 0) {
        for (const id of retryAfterFlush) {
          this.#pending.add(id);
        }
        this.#schedule(maxBackoffMs || this.#config.debounceMs);
      }
    }
  }
}
