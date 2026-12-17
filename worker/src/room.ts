/**
 * Zero-Knowledge Durable Object room using Cloudflare WebSocket Hibernation API.
 *
 * Security invariants (pa-remote GT-02 / GT-05):
 * - NEVER holds host private keys, device tokens, or plaintext SDP/chat.
 * - ONLY forwards opaque base64 Noise IK ciphertext blobs between the single host socket
 *   and connected mobile peer sockets.
 * - Hibernation API bills 0 compute duration while sockets are idle.
 */

interface SocketAttachment {
  role: "host" | "peer";
  peerId: string;
}

interface RelayEnvelope {
  t: "blob" | "peer.closed" | "ping" | "pong";
  peer?: string;
  blob?: string;
}

const MAX_BLOB_BYTES = 1024 * 1024; // 1 MiB Workers DO frame guardrail

export class RemoteRoom {
  private readonly ctx: DurableObjectState;

  constructor(ctx: DurableObjectState) {
    this.ctx = ctx;
  }

  async fetch(request: Request): Promise<Response> {
    if (request.headers.get("upgrade")?.toLowerCase() !== "websocket") {
      return new Response("Expected WebSocket upgrade", { status: 426 });
    }
    const url = new URL(request.url);
    const role = url.searchParams.get("role") === "host" ? "host" : "peer";

    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);

    if (role === "host") {
      // Replace any previous host connection for this room cleanly.
      for (const ws of this.ctx.getWebSockets("host")) {
        try { ws.close(4009, "host-replaced"); } catch { /* ignore */ }
      }
      const attachment: SocketAttachment = { role: "host", peerId: "host" };
      this.ctx.acceptWebSocket(server, ["host"]);
      server.serializeAttachment(attachment);
    } else {
      if (!this.ctx.getWebSockets("host").some(ws => ws.readyState === WebSocket.OPEN)) {
        return new Response("Host offline", { status: 503 });
      }
      if (this.ctx.getWebSockets("peer").length >= 32) return new Response("Room full", { status: 429 });
      const peerId = crypto.randomUUID().replaceAll("-", "").slice(0, 16);
      const attachment: SocketAttachment = { role: "peer", peerId };
      this.ctx.acceptWebSocket(server, ["peer", `peer:${peerId}`]);
      server.serializeAttachment(attachment);
    }

    return new Response(null, { status: 101, webSocket: client });
  }

  async webSocketMessage(ws: WebSocket, message: string | ArrayBuffer): Promise<void> {
    const raw = typeof message === "string" ? message : new TextDecoder().decode(message);
    if (raw.length > MAX_BLOB_BYTES) {
      ws.close(1009, "frame-too-large");
      return;
    }
    let env: RelayEnvelope;
    try {
      env = JSON.parse(raw) as RelayEnvelope;
    } catch {
      return;
    }
    if (!env) return;
    if (env.t === "ping") {
      ws.send(JSON.stringify({ t: "pong" }));
      return;
    }
    if (env.t !== "blob" || typeof env.blob !== "string" || env.blob.length === 0) {
      return;
    }

    const meta = ws.deserializeAttachment() as SocketAttachment | null;
    if (!meta) return;

    if (meta.role === "peer") {
      const hosts = this.ctx.getWebSockets("host").filter(s => s.readyState === WebSocket.OPEN);
      if (hosts.length === 0) {
        ws.close(4503, "host-offline");
        return;
      }
      const out: RelayEnvelope = { t: "blob", peer: meta.peerId, blob: env.blob };
      hosts[0].send(JSON.stringify(out));
    } else if (meta.role === "host" && typeof env.peer === "string" && env.peer.length > 0) {
      const peers = this.ctx.getWebSockets(`peer:${env.peer}`);
      if (peers.length > 0) {
        peers[0].send(JSON.stringify({ t: "blob", blob: env.blob } satisfies RelayEnvelope));
      }
    }
  }

  async webSocketClose(ws: WebSocket): Promise<void> {
    const meta = ws.deserializeAttachment() as SocketAttachment | null;
    if (!meta) return;
    if (meta.role === "host" && !this.ctx.getWebSockets("host").some(s => s !== ws && s.readyState === WebSocket.OPEN)) {
      for (const peer of this.ctx.getWebSockets("peer")) peer.close(4503, "host-offline");
    } else if (meta.role === "peer") {
      const hosts = this.ctx.getWebSockets("host");
      if (hosts.length > 0) {
        try {
          hosts[0].send(JSON.stringify({ t: "peer.closed", peer: meta.peerId } satisfies RelayEnvelope));
        } catch { /* ignore */ }
      }
    }
  }
}
