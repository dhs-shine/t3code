import type { approvalQueue } from "./AapApprovals.ts";
import { openRelay, relayUrl } from "./AapRelaySocket.ts";
import {
  deterministicUuidV5,
  redactSensitiveText,
  truncateUtf8,
  type AapSyncConfig,
  type AapSyncThreadSnapshot,
} from "./AapSyncCore.ts";

type Update = {
  id: string;
  threadId: string;
  runId: string | null;
  role: string;
  text: string;
  streaming: boolean;
};
type Cursor = {
  session: string;
  run: string;
  turn: string;
  message?: string;
  sent: string;
  pending?: Update;
};
const uuid = /^[\da-f]{8}-(?:[\da-f]{4}-){3}[\da-f]{12}$/i;

// Never release a partially generated credential. Custom values can contain spaces.
function safeText(update: Update, secrets: readonly string[]) {
  const { text } = redactSensitiveText(update.text, secrets);
  if (!update.streaming) return text;
  let end = text.length;
  for (const secret of secrets) {
    if (/\s/u.test(secret)) end = Math.min(end, Math.max(0, text.length - secret.length + 1));
  }
  while (end > 0 && !/\s/u.test(text[end - 1]!)) end--;
  return text.slice(0, end);
}

export function liveDeltas(
  socket: { send: (data: string) => boolean; stop: () => void },
  secrets: readonly string[],
  approvals?: ReturnType<typeof approvalQueue>,
) {
  const cursors = new Map<string, Cursor>();
  let timer: ReturnType<typeof setTimeout> | undefined;
  let stopped = false;
  function flush() {
    clearTimeout(timer);
    timer = undefined;
    for (const cursor of cursors.values()) {
      const update = cursor.pending;
      if (!update) continue;
      delete cursor.pending;
      const text = safeText(update, secrets);
      if (!text.startsWith(cursor.sent)) continue;
      let suffix = text.slice(cursor.sent.length);
      cursor.sent = text;
      while (suffix) {
        const delta = truncateUtf8(suffix, 2048).text;
        if (
          !socket.send(
            JSON.stringify({
              session_id: cursor.session,
              event: "assistant_delta",
              client_turn_id: cursor.turn,
              delta,
            }),
          )
        )
          break;
        suffix = suffix.slice(delta.length);
      }
    }
  }
  return {
    grant(
      thread: string,
      run: string | null,
      receipt?: Record<string, unknown>,
      snapshot?: AapSyncThreadSnapshot,
    ) {
      const session = receipt?.session_id;
      const mode = receipt?.effective_sync_mode;
      if (
        stopped ||
        !run ||
        typeof session !== "string" ||
        !uuid.test(session) ||
        (mode !== "full_encrypted" && mode !== "transcript_only")
      ) {
        approvals?.clear(thread);
        cursors.delete(thread);
        return;
      }
      if (mode === "full_encrypted" && snapshot)
        approvals?.sync(thread, session, run, snapshot, socket.send);
      else approvals?.clear(thread);
      const prev = cursors.get(thread);
      if (prev?.run === run && prev.session === session) return;
      if (!prev && cursors.size >= 64) {
        const oldest = cursors.keys().next().value!;
        approvals?.clear(oldest);
        cursors.delete(oldest);
      }
      cursors.set(thread, {
        session,
        run,
        turn: deterministicUuidV5("t3code:run:" + run),
        sent: "",
      });
    },
    update(message: Update) {
      const cursor = cursors.get(message.threadId);
      if (!cursor || cursor.run !== message.runId || message.role !== "assistant") return;
      if (message.text.length > 65536) {
        cursors.delete(message.threadId);
        return;
      }
      if (message.id !== cursor.message) {
        if (!message.streaming) return;
        cursor.message = message.id;
        cursor.sent = "";
      }
      cursor.pending = message;
      timer ??= setTimeout(flush, 100);
    },
    flush,
    stop() {
      if (stopped) return;
      stopped = true;
      clearTimeout(timer);
      approvals?.clear();
      cursors.clear();
      socket.stop();
    },
  };
}

export function startLive(
  config: AapSyncConfig,
  warn: (msg: string) => void,
  enabled = process.env.AAP_SYNC_LIVE_DELTAS === "true",
  approvals?: ReturnType<typeof approvalQueue>,
) {
  if (!enabled || config.syncMode === "metadata_only") return;
  const url = relayUrl(config);
  if (!url) return;
  try {
    return liveDeltas(
      openRelay(config, url, warn, undefined, approvals),
      config.redactSecretValues ?? [],
      approvals,
    );
  } catch {
    warn("AAP live relay unavailable");
    return;
  }
}
