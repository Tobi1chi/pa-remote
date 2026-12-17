/**
 * pa-remote Zero-Knowledge Cloudflare Worker (relay_bootstrap).
 *
 * Exposes ONLY two minimal endpoints (GT-05):
 *   1. GET  /room/:roomId        -> WebSocket upgrade into hibernating Durable Object (Noise blobs only)
 *   2. POST /turn-credentials    -> Issues short-lived Cloudflare Realtime TURN credentials (1 TB/mo free)
 *
 * Zero-Trust rule: NEVER serves client HTML/JS UI, NEVER sees plaintext chat/SDP/media.
 */

import { RemoteRoom } from "./room.ts";

export { RemoteRoom };

export interface Env {
  ROOMS: DurableObjectNamespace;
  RELAY_ACCESS_TOKEN?: string;
  CF_TURN_TOKEN_ID?: string;
  CF_TURN_API_TOKEN?: string;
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

    // 1. Anonymous room WebSocket upgrade (/room/<sha256-room-id>?role=host|peer)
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

    // 2. Short-lived Cloudflare Realtime TURN credential issuance (1 TB/month free tier)
    if (url.pathname === "/turn-credentials" && request.method === "POST") {
      if (!await authorized(request, env)) return json(401, { error: "unauthorized" });
      const tokenId = env.CF_TURN_TOKEN_ID?.trim();
      const apiToken = env.CF_TURN_API_TOKEN?.trim();
      if (!tokenId || !apiToken) {
        return json(200, {
          iceServers: [{ urls: ["stun:stun.cloudflare.com:3478"] }],
        });
      }
      const cfRes = await fetch(
        `https://rtc.live.cloudflare.com/v1/turn/keys/${encodeURIComponent(tokenId)}/credentials/generate-ice-servers`,
        {
          method: "POST",
          headers: {
            authorization: `Bearer ${apiToken}`,
            "content-type": "application/json",
          },
          body: JSON.stringify({ ttl: 3600 }),
        },
      );
      if (!cfRes.ok) {
        return json(502, { error: "turn-upstream-error" });
      }
      const payload = await cfRes.json();
      return json(200, payload);
    }

    return json(404, { error: "not-found" });
  },
};
