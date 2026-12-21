import { createHash, randomUUID } from "node:crypto";
import type { createEdge } from "./edge.ts";

type Fields = Record<string, unknown>;
type Method = {
  accepts(data: unknown): boolean;
  returns(value: unknown): boolean;
  run(data: unknown, context: { device: string; app: string; signal: AbortSignal }): Promise<unknown>;
};
type Route = { device: string; app: string; method: string };
type Pending = Route & {
  owner: string;
  expires: number;
  data: unknown;
  claimed: boolean;
  finish: (v: Fields) => void;
};
const key = (r: Route) => JSON.stringify([r.device, r.app, r.method]);
const valid = (v: unknown): v is string => typeof v === "string" && /^[a-zA-Z0-9._-]{1,128}$/.test(v);

// Registered by local Cordis plugins. No method maps to an arbitrary URL or shell.
export function createExtensions(edge: ReturnType<typeof createEdge>) {
  const methods = new Map<string, Method>();
  const pending = new Map<string, Pending>();
  const seen = new Map<
    string,
    { until: number; answer: Promise<Fields>; controller: AbortController; result?: Fields }
  >();
  const registered = new Map<string, { until: number; owner: string }>();
  const streams = new Map<string, { until: number; seq: number; rate: number; next: number }>();
  function register(route: Route, service: Method) {
    const k = key(route);
    if (methods.has(k)) throw Error("duplicate extension service");
    methods.set(k, service);
    return () => {
      if (methods.get(k) === service) methods.delete(k);
    };
  }
  function call(route: Route, data: unknown, deadlineMs = 15_000): Promise<Fields> {
    const lease = registered.get(key(route));
    if (!lease || lease.until < Date.now()) return Promise.resolve({ error: "unavailable" });
    if (pending.size >= 64 || Buffer.byteLength(JSON.stringify(data ?? null)) > 16384)
      return Promise.resolve({ error: "busy" });
    return new Promise((resolve) => {
      const id = randomUUID();
      const timeout = Math.max(1, Math.min(deadlineMs, 30000));
      const timer = setTimeout(
        () => finish({ error: pending.get(id)?.claimed ? "outcome_unknown" : "timeout" }),
        timeout,
      );
      function finish(reply: Fields) {
        clearTimeout(timer);
        pending.delete(id);
        resolve(reply);
      }
      pending.set(id, {
        ...route,
        owner: lease.owner,
        expires: Date.now() + timeout,
        data,
        claimed: false,
        finish,
      });
    });
  }
  async function handle(device: string, token: string, input: Fields): Promise<Fields> {
    const { app, method, op, id, data } = input;
    if (!valid(input.owner) || !valid(app) || !valid(id) || !valid(method)) return { error: "invalid" };
    const route = { device, app, method };
    const owner = createHash("sha256")
      .update(JSON.stringify([token, device, app, input.owner]))
      .digest("hex");
    const k = key(route),
      now = Date.now();
    for (const [name, row] of seen) if (row.until < now) seen.delete(name);
    for (const [name, row] of streams) if (row.until < now) streams.delete(name);
    for (const [name, time] of registered) if (time.until < now) registered.delete(name);
    if (op === "poll") {
      registered.set(k, { until: now + 15000, owner });
      for (const [request, p] of pending) {
        if (p.owner !== owner || key(p) !== k || p.claimed || p.expires <= now) continue;
        p.claimed = true;
        return { request, method, expires: p.expires, data: p.data };
      }
      return { ok: true };
    }
    if (op === "reply") {
      const job = pending.get(id);
      if (!job?.claimed || job.owner !== owner || key(job) !== k || job.expires <= now)
        return { error: "expired" };
      job.finish({ ok: true, data });
      return { ok: true };
    }
    if (op === "event.publish") {
      const reportId =
        "ext-" +
        createHash("sha256")
          .update(JSON.stringify([owner, method, id]))
          .digest("hex");
      const ack = await edge.sync(
        device,
        token,
        {
          v: 1,
          reports: [
            {
              id: reportId,
              kind: "report",
              at: now,
              data: { entity: `derived.extension.${app}`, event: method, state: data },
            },
          ],
        },
        false,
      );
      return ack?.ackReports.includes(reportId) ? { ok: true } : { error: "pending" };
    }
    if (op === "service.status" || op === "service.cancel") {
      if (!valid(input.request)) return { error: "invalid" };
      const previous = seen.get(JSON.stringify([owner, k, "service.call", input.request]));
      if (!previous) return { error: "outcome_unknown" };
      if (previous.result) return previous.result;
      if (op === "service.cancel") {
        previous.controller.abort();
        return { error: "outcome_unknown" };
      }
      return { state: "pending" };
    }
    const service = methods.get(k);
    if (!service) return { error: "unregistered" };
    const ref = JSON.stringify([owner, k, op, id]);
    const cached = seen.get(ref);
    if (cached) return cached.answer;
    if (seen.size >= 2048) return { error: "busy" };
    if (input.deadline != null && (typeof input.deadline !== "number" || input.deadline <= now))
      return { error: "expired" };
    const controller = new AbortController();
    async function invoke(service: Method): Promise<Fields> {
      if (Buffer.byteLength(JSON.stringify(data ?? null)) > 16384) return { error: "too-large" };
      const stream = JSON.stringify([owner, k, input.stream]);
      if (op === "stream.open") {
        if (!valid(input.stream) || streams.size >= 32) return { error: "invalid-stream" };
        const rate = Math.max(1, Math.min(30, Number(input.rate) || 10));
        streams.set(stream, { until: now + 30000, seq: 0, rate, next: now });
        return { ok: true, rate, reliable: true, maxBytes: 16384 };
      }
      if (op === "stream.close") {
        streams.delete(stream);
        return { ok: true };
      }
      if (op === "stream.write") {
        const state = streams.get(stream);
        if (!state || input.seq !== state.seq + 1) return { error: "out-of-order" };
        if (state.next > now) return { error: "busy" };
        if (!service.accepts(data)) return { error: "schema" };
        state.next = now + 1000 / state.rate;
        state.seq++;
        state.until = now + 30000;
      } else if (op !== "service.call") return { error: "unsupported" };
      if (op === "service.call" && !service.accepts(data)) return { error: "schema" };
      const ms =
        typeof input.deadline === "number"
          ? Math.max(1, Math.min(10000, Math.floor(input.deadline - now)))
          : 10000;
      const signal = AbortSignal.any([controller.signal, AbortSignal.timeout(ms)]);
      const value = await Promise.race([
        service.run(data, { device, app: route.app, signal }),
        new Promise((_, reject) => {
          signal.addEventListener("abort", () => reject(Error("timeout")), { once: true });
        }),
      ]);
      if (!service.returns(value) || Buffer.byteLength(JSON.stringify(value ?? null)) > 16384)
        return { error: "invalid-response" };
      return { ok: true, data: value };
    }
    const answer = invoke(service).catch(() => ({ error: "outcome_unknown" }));
    seen.set(ref, { until: now + 60000, answer, controller });
    void answer.then((value) => {
      const entry = seen.get(ref);
      if (entry?.answer === answer) entry.result = value;
    });
    return answer;
  }
  return {
    register,
    call,
    handle,
    close() {
      for (const p of pending.values()) p.finish({ error: "closed" });
      for (const item of seen.values()) item.controller.abort();
      registered.clear();
      seen.clear();
      streams.clear();
      methods.clear();
    },
  };
}
