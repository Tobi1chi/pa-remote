const sources = {
  notifications: "手机通知",
  location: "手机位置",
  steps: "手机步数",
  usage: "手机屏幕使用",
} as const;

interface SenseEvent {
  id: string;
  kind: string;
  at: string;
  summary: string;
  refs: string[];
  data: Record<string, number>;
}

interface Sink {
  event(event: SenseEvent): Promise<void>;
  state(state: { status: "connected" }): void;
}

export interface MobileSenseGateway {
  register(connector: {
    id: string;
    label: string;
    capabilities: { push: boolean; days: boolean; search: boolean; read: boolean };
    start(sink: Sink): void;
    stop(): void;
  }): () => Promise<void>;
}

export function createMobileSense(gateway: () => MobileSenseGateway | undefined) {
  let current: MobileSenseGateway | undefined;
  const sinks = new Map<string, Promise<Sink>>();
  const disposers: (() => Promise<void>)[] = [];

  const clear = async () => {
    sinks.clear();
    await Promise.allSettled(disposers.splice(0).map(dispose => dispose()));
  };

  async function publish(device: string, body: Record<string, unknown>): Promise<number> {
    const { source, id, at, value, latitude, longitude, from } = body;
    if (typeof source !== "string" || !Object.hasOwn(sources, source) ||
        typeof id !== "string" || !/^[a-z0-9-]{1,64}$/i.test(id) ||
        typeof at !== "number" || !Number.isSafeInteger(at) || at < 0 || at > Date.now() + 60_000) return 400;
    let data: Record<string, number>;
    if (source === "location") {
      if (typeof latitude !== "number" || typeof longitude !== "number" ||
          !Number.isFinite(latitude) || !Number.isFinite(longitude) ||
          Math.abs(latitude) > 90 || Math.abs(longitude) > 180) return 400;
      data = { latitude: Math.round(latitude * 100) / 100, longitude: Math.round(longitude * 100) / 100 };
    } else {
      if (typeof value !== "number" || !Number.isSafeInteger(value) || value < 0 || (source === "usage" && value > 1500)) return 400;
      data = { value };
      if (source === "steps") {
        if (typeof from !== "number" || !Number.isSafeInteger(from) || from < 0 || from > at) return 400;
        data.from = from;
      }
    }
    const service = gateway();
    if (service !== current) {
      void clear();
      current = service;
    }
    if (!service) return 503;
    let sink = sinks.get(source);
    const label = sources[source as keyof typeof sources];
    if (!sink) {
      const ready = Promise.withResolvers<Sink>();
      disposers.push(service.register({
        id: `mobile-${source}`, label,
        capabilities: { push: true, days: false, search: false, read: false },
        start(sink) { sink.state({ status: "connected" }); ready.resolve(sink); },
        stop() { ready.reject(new Error("source stopped")); },
      }));
      sink = ready.promise;
      sinks.set(source, sink);
    }
    await (await sink).event({
      id: `${device}-${id}`,
      kind: "mobile.sample",
      at: new Date(at).toISOString(),
      summary: `${label}已同步`,
      refs: [],
      data,
    });
    return 200;
  }
  return { publish, clear };
}
