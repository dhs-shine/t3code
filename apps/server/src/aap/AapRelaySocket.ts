// oxlint-disable effecttsgo/node-builtin-import -- standalone outbound device transport shares the sync client's PEM files.
import * as NodeFS from "node:fs";
import { Agent, WebSocket } from "undici";
import type { AapSyncConfig } from "./AapSyncCore.ts";

export function relayUrl(sync: AapSyncConfig) {
  const url = new URL(sync.apiUrl);
  const local = ["localhost", "127.0.0.1", "[::1]"].includes(url.hostname);
  if (!local && (url.protocol !== "https:" || !sync.clientCertPemPath || sync.spkiHeader))
    return null;
  if (!sync.clientCertPemPath && !sync.spkiHeader) return null;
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
  return url;
}

export const terminalStatus = (status: number) => [401, 403, 404].includes(status);
export function openRelay(
  sync: AapSyncConfig,
  url: URL,
  warn: (message: string) => void,
  command?: { caps: string; receive: (raw: string) => Promise<unknown> },
  approvals?: { receive(raw: string): Promise<void>; clear(): void },
) {
  const name = command ? "command" : "live";
  let stopped = false,
    attempt = 0,
    timer: ReturnType<typeof setTimeout> | undefined,
    active: WebSocket | undefined;
  const pem = sync.clientCertPemPath ? NodeFS.readFileSync(sync.clientCertPemPath) : undefined;
  const agent = new Agent({
    connect: {
      ...(pem ? { cert: pem, key: pem } : {}),
      ...(sync.serverCaPemPath ? { ca: NodeFS.readFileSync(sync.serverCaPemPath) } : {}),
    },
  });
  const dispatcher = agent.compose((dispatch) => (opts, handler) => {
    const start = handler.onResponseStart?.bind(handler);
    handler.onResponseStart = (controller, status, headers, message) => {
      if (terminalStatus(status)) {
        stopped = true;
        warn(`AAP ${name} relay authorization denied`);
      }
      start?.(controller, status, headers, message);
    };
    return dispatch(opts, handler);
  });
  function open() {
    if (stopped) return;
    const ws = new WebSocket(url, {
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
      if (command) ws.send(command.caps);
    };
    ws.onmessage = (event) => {
      if (stopped || ws !== active || typeof event.data !== "string") {
        ws.close();
        return;
      }
      if (!command) {
        if (!approvals) ws.close();
        else
          void approvals
            .receive(event.data)
            .catch(() => warn("AAP one-shot approval was not applied"));
        return;
      }
      void command
        .receive(event.data)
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
      if (!stopped) warn(`AAP ${name} relay connection failed`);
    };
    ws.onclose = () => {
      approvals?.clear();
      clearTimeout(deadline);
      if (!stopped)
        timer = setTimeout(
          open,
          Math.min(30000, 1000 * 2 ** Math.min(attempt++, 5)) * (0.75 + Math.random() * 0.25),
        );
    };
  }
  open();
  return {
    send(frame: string) {
      if (
        stopped ||
        !active ||
        active.readyState !== WebSocket.OPEN ||
        active.bufferedAmount > 16384
      )
        return false;
      try {
        active.send(frame);
        return true;
      } catch {
        return false;
      }
    },
    stop() {
      stopped = true;
      clearTimeout(timer);
      active?.close();
      void agent.destroy();
    },
  };
}
