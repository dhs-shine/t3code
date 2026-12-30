// oxlint-disable effecttsgo/node-builtin-import -- standalone outbound device transport shares the sync client's PEM files.
import { readFileSync } from "node:fs";
import { Agent, WebSocket } from "undici";
import { loadAapSyncConfigFromEnv } from "./AapSyncCore.ts";

export const modes = ["supervised", "auto_accept_edits", "auto", "full_access"] as const;
const COMMAND_TTL_MS = 60_000;
const MAX_CLOCK_SKEW_MS = 5_000;
type Mode = (typeof modes)[number];
const validId = (s: unknown): s is string =>
  typeof s === "string" && /^[a-zA-Z0-9_.:@-]{1,200}$/.test(s);
const list = (s?: string) => [
  ...new Set(
    (s ?? "")
      .split(",")
      .map((x) => x.trim())
      .filter(Boolean),
  ),
];
const isMode = (v: unknown): v is Mode => modes.some((m) => m === v);
export function commandConfig(env: NodeJS.ProcessEnv = process.env) {
  if (env.AAP_SYNC_ACCEPT_COMMANDS !== "true") return null;
  const sync = loadAapSyncConfigFromEnv(env);
  if (!sync) return null;
  const url = new URL(sync.apiUrl);
  const local = ["localhost", "127.0.0.1", "[::1]"].includes(url.hostname);
  if (!local && (url.protocol !== "https:" || !sync.clientCertPemPath || sync.spkiHeader))
    return null;
  if (!sync.clientCertPemPath && !sync.spkiHeader) return null;
  const projects = list(env.AAP_SYNC_ALLOWED_PROJECT_IDS);
  const selection = list(env.AAP_SYNC_ALLOWED_MODELS);
  const max = env.AAP_SYNC_MAX_RUNTIME_MODE ?? "supervised";
  if (
    !isMode(max) ||
    !projects.length ||
    projects.length > 64 ||
    !projects.every(validId) ||
    !selection.length
  )
    return null;
  const providers = new Map<string, string[]>();
  for (const pair of selection) {
    const [provider, model, ...extra] = pair.split(":");
    if (
      !validId(provider) ||
      !validId(model) ||
      extra.length ||
      !["codex", "claude_code", "cline", "generic_acp", "pi"].includes(provider)
    )
      return null;
    const models = providers.get(provider) ?? [];
    models.push(model);
    if (models.length > 64) return null;
    providers.set(provider, models);
  }
  const worktree = env.AAP_SYNC_ALLOW_WORKTREE === "true";
  const caps = JSON.stringify({
    event: "device_capabilities",
    protocol_version: 1,
    client_kind: "t3code",
    max_runtime_mode: max,
    allow_worktree: worktree,
    projects: projects.map((project_id) => ({ project_id, title: project_id })),
    providers: [...providers].map(([provider_instance_id, models]) => ({
      provider_instance_id,
      models,
      supported_runtime_modes: modes.slice(0, modes.indexOf(max) + 1),
    })),
  });
  if (Buffer.byteLength(caps) > 16384) return null;
  url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
  url.pathname =
    url.pathname.replace(/\/+$/, "") +
    "/api/organizations/" +
    encodeURIComponent(sync.orgId) +
    "/projects/" +
    encodeURIComponent(sync.projectId) +
    "/local-agent/devices/" +
    encodeURIComponent(sync.deviceId) +
    "/relay";
  url.search = "?accept_commands=true";
  return { sync, url, projects, providers, max, worktree, caps };
}
type Config = NonNullable<ReturnType<typeof commandConfig>>;
export interface Command {
  event: "command";
  command_id: string;
  kind: "launch" | "send" | "interrupt";
  t3_project_id: string;
  external_session_id: string | null;
  title: string | null;
  prompt: string | null;
  runtime_mode: Mode;
  workspace_strategy: "root" | "worktree";
  send_mode: "auto" | "queue" | "steer" | "restart" | null;
  model_selection: { provider_instance_id: string; model: string };
  redacted: boolean;
  expires_at: string;
}
function parse(raw: string): Command | null {
  if (Buffer.byteLength(raw) > 16384) return null;
  let c: Command;
  try {
    c = JSON.parse(raw);
  } catch {
    return null;
  }
  if (
    !c ||
    c.event !== "command" ||
    !validId(c.command_id) ||
    !/^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$/.test(c.command_id) ||
    Object.keys(c).length !== 13 ||
    !validId(c.t3_project_id) ||
    !isMode(c.runtime_mode) ||
    typeof c.redacted !== "boolean" ||
    typeof c.expires_at !== "string" ||
    !Number.isFinite(Date.parse(c.expires_at)) ||
    !["root", "worktree"].includes(c.workspace_strategy) ||
    !["launch", "send", "interrupt"].includes(c.kind) ||
    !validId(c.model_selection?.provider_instance_id) ||
    !validId(c.model_selection.model) ||
    Object.keys(c.model_selection).length !== 2 ||
    (c.kind === "launch" ? c.external_session_id !== null : !validId(c.external_session_id)) ||
    (c.title !== null &&
      (c.kind !== "launch" ||
        typeof c.title !== "string" ||
        !c.title.trim() ||
        Buffer.byteLength(c.title) > 200 ||
        /\p{Cc}/u.test(c.title))) ||
    (c.send_mode !== null &&
      (c.kind !== "send" || !["auto", "steer", "queue", "restart"].includes(c.send_mode))) ||
    (c.kind === "interrupt"
      ? c.prompt !== null
      : typeof c.prompt !== "string" ||
        !c.prompt.trim() ||
        Buffer.byteLength(c.prompt) > 4096 ||
        /\p{Cc}/u.test(c.prompt.replaceAll(/[\n\r\t]/g, "")))
  )
    return null;
  return c;
}
export type Outcome =
  | { thread: string }
  | {
      reason:
        | "thread_not_found"
        | "project_not_allowed"
        | "runtime_mode_denied"
        | "worktree_denied"
        | "provider_unavailable"
        | "expired";
    };
export type Execute = (command: Command) => Promise<Outcome>;
export function receiver(config: Config, execute: Execute) {
  const seen = new Map<string, number>();
  let busy = false;
  return async (raw: string) => {
    const c = parse(raw);
    if (!c) return null;
    const base = { event: "command_ack", command_id: c.command_id };
    const reject = (reason_code: string) => ({ ...base, status: "rejected", reason_code });
    const now = Date.now(),
      expiry = Date.parse(c.expires_at);
    if (expiry <= now || expiry > now + COMMAND_TTL_MS + MAX_CLOCK_SKEW_MS)
      return reject("expired");
    if (!config.projects.includes(c.t3_project_id)) return reject("project_not_allowed");
    if (
      !config.providers
        .get(c.model_selection.provider_instance_id)
        ?.includes(c.model_selection.model)
    )
      return reject("provider_unavailable");
    if (modes.indexOf(c.runtime_mode) > modes.indexOf(config.max))
      return reject("runtime_mode_denied");
    if (c.workspace_strategy === "worktree" && !config.worktree) return reject("worktree_denied");
    for (const [id, until] of seen) if (until <= now) seen.delete(id);
    if (seen.has(c.command_id)) return reject("duplicate");
    if (busy || seen.size >= 1024) return reject("busy");
    seen.set(c.command_id, expiry);
    busy = true;
    try {
      const result = await execute(c);
      return "thread" in result
        ? { ...base, status: "accepted", external_session_id: result.thread }
        : reject(result.reason);
    } catch {
      return { ...base, status: "failed", reason_code: "execution_error" };
    } finally {
      busy = false;
    }
  };
}
export const terminalStatus = (status: number) => [401, 403, 404].includes(status);
export function connect(config: Config, execute: Execute, warn: (message: string) => void) {
  const receive = receiver(config, execute),
    sync = config.sync;
  let stopped = false,
    attempt = 0,
    timer: ReturnType<typeof setTimeout> | undefined,
    active: WebSocket | undefined;
  const pem = sync.clientCertPemPath ? readFileSync(sync.clientCertPemPath) : undefined;
  const agent = new Agent({
    connect: {
      ...(pem ? { cert: pem, key: pem } : {}),
      ...(sync.serverCaPemPath ? { ca: readFileSync(sync.serverCaPemPath) } : {}),
    },
  });
  const dispatcher = agent.compose((dispatch) => (opts, handler) => {
    const start = handler.onResponseStart?.bind(handler);
    handler.onResponseStart = (controller, status, headers, message) => {
      if (terminalStatus(status)) {
        stopped = true;
        warn("AAP command relay authorization denied");
      }
      start?.(controller, status, headers, message);
    };
    return dispatch(opts, handler);
  });
  function open() {
    if (stopped) return;
    const ws = new WebSocket(config.url, {
      dispatcher,
      headers: {
        cookie: "foundation_session=" + sync.token,
        origin: sync.origin,
        ...(sync.spkiHeader ? { "x-client-cert-spki-sha256": sync.spkiHeader } : {}),
      },
    });
    active = ws;
    const deadline = setTimeout(() => ws.close(), 10000);
    ws.onopen = () => {
      clearTimeout(deadline);
      attempt = 0;
      ws.send(config.caps);
    };
    ws.onmessage = (event) => {
      if (stopped || ws !== active || typeof event.data !== "string") {
        ws.close();
        return;
      }
      void receive(event.data)
        .then((ack) => {
          if (stopped || ws !== active) return;
          if (!ack || ws.bufferedAmount > 16384) {
            ws.close();
            return;
          }
          if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(ack));
        })
        .catch(() => {
          if (!stopped && ws === active) ws.close();
        });
    };
    ws.onerror = () => {
      if (!stopped) warn("AAP command relay connection failed");
    };
    ws.onclose = () => {
      clearTimeout(deadline);
      if (!stopped)
        timer = setTimeout(
          open,
          Math.min(30000, 1000 * 2 ** Math.min(attempt++, 5)) * (0.75 + Math.random() * 0.25),
        );
    };
  }
  open();
  return () => {
    stopped = true;
    clearTimeout(timer);
    active?.close();
    void agent.destroy();
  };
}
