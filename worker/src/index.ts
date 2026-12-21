/**
 * pa-remote Zero-Knowledge Cloudflare Worker (relay_bootstrap).
 *
 * GET /room/:roomId upgrades to a hibernating Durable Object for Noise frames.
 * Zero-Trust rule: NEVER serves client HTML/JS UI, NEVER sees plaintext chat/media.
 */

import { RemoteRoom } from "./room.ts";

export { RemoteRoom };

export interface Env {
  ROOMS: DurableObjectNamespace;
  RELAY_ACCESS_TOKEN?: string;
}

const ROOM_ID_RE = /^[a-f0-9]{32,64}$/i;

function timingSafeEqual(a: string, b: string): boolean {
  if (a.length !== b.length) return false;
  let diff = 0;
  for (let i = 0; i < a.length; i++) diff |= a.charCodeAt(i) ^ b.charCodeAt(i);
  return diff === 0;
}

async function authorized(request: Request, env: Env, room?: string): Promise<boolean> {
  const expected = env.RELAY_ACCESS_TOKEN?.trim();
  if (!expected) return false;
  const auth = request.headers.get("authorization") ?? "";
  if (!auth.startsWith("Bearer ")) return false;
  const token = auth.slice(7).trim();
  if (!room) return timingSafeEqual(token, expected);
  // Only the host holds the master secret. The QR grants peer access to one room.
  if (!/^[a-f0-9]{64}$/.test(token)) return false;
  const bytes = new TextEncoder();
  const key = await crypto.subtle.importKey("raw", bytes.encode(expected), { name: "HMAC", hash: "SHA-256" }, false, ["verify"]);
  const signature = Uint8Array.from((token.match(/../g) ?? []), s => parseInt(s, 16));
  return crypto.subtle.verify("HMAC", key, signature, bytes.encode("peer:" + room));
}

function json(status: number, body: unknown): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json; charset=utf-8", "cache-control": "no-store" },
  });
}

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const url = new URL(request.url);

    if (url.pathname === "/health") {
      return json(200, { ok: true, service: "pa-remote-relay", zeroKnowledge: true });
    }

    // Authenticated room WebSocket upgrade (/room/<sha256-room-id>?role=host|peer)
    if (url.pathname.startsWith("/room/")) {
      const roomId = url.pathname.slice("/room/".length);
      if (!ROOM_ID_RE.test(roomId)) {
        return json(400, { error: "invalid-room-id" });
      }
      const role = url.searchParams.get("role");
      if (role !== "host" && role !== "peer") return json(400, { error: "invalid-role" });
      if (!await authorized(request, env, role === "peer" ? roomId : undefined)) {
        return json(401, { error: "unauthorized" });
      }
      const stub = env.ROOMS.get(env.ROOMS.idFromName(roomId));
      return stub.fetch(request);
    }

    return json(404, { error: "not-found" });
  },
};
