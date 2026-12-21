import { randomUUID } from "node:crypto";
import { createConnection } from "node:net";

export interface IpcResponse<T = unknown> {
  id: string;
  ok: boolean;
  result?: T;
  error?: string;
}

/** Calls the Rust sidecar over its 0600 Unix Domain Socket with the startup token. */
export class SidecarIpcClient {
  private readonly socketPath: string;
  private readonly token: string;

  constructor(socketPath: string, token: string) {
    this.socketPath = socketPath;
    this.token = token;
  }

  call<T = unknown>(method: string, params?: unknown, timeoutMs = 5000): Promise<T> {
    return new Promise<T>((resolve, reject) => {
      const id = randomUUID();
      const socket = createConnection({ path: this.socketPath });
      let buffer = "";
      let settled = false;

      const finish = (err?: Error, value?: T) => {
        if (settled) return;
        settled = true;
        clearTimeout(timer);
        socket.destroy();
        if (err) reject(err);
        else resolve(value as T);
      };

      const timer = setTimeout(() => finish(new Error(`IPC timeout: ${method}`)), timeoutMs);
      timer.unref();

      socket.on("error", err => finish(err));
      socket.on("connect", () => {
        const line = JSON.stringify({ id, token: this.token, method, ...(params === undefined ? {} : { params }) });
        socket.write(`${line}\n`);
      });
      socket.on("data", chunk => {
        buffer += chunk.toString("utf8");
        const idx = buffer.indexOf("\n");
        if (idx === -1) return;
        const line = buffer.slice(0, idx).trim();
        try {
          const resp = JSON.parse(line) as IpcResponse<T>;
          if (!resp.ok) finish(new Error(resp.error ?? `IPC failed: ${method}`));
          else finish(undefined, resp.result);
        } catch (err) {
          finish(err instanceof Error ? err : new Error(String(err)));
        }
      });
      socket.on("end", () => finish(new Error(`IPC closed before reply: ${method}`)));
    });
  }
}
