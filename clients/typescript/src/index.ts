// Minimal RelayQ client for Node 18+ and browsers (uses fetch). No dependencies.
//
// submit() retries network errors and 502/503/504 with the same body, so the
// idempotency key turns a retry after a lost response into the original job.

export type Status = "ready" | "scheduled" | "running" | "succeeded" | "dead" | "cancelled";

export interface Job {
  id: number;
  queue: string;
  key: string;
  status: Status;
  attempts: number;
  attempt_seq: number;
  max_attempts: number;
  cancel_requested: boolean;
  last_error?: string;
  progress?: unknown;
}

export interface SubmitRequest {
  queue: string;
  /** Derive from the business operation (e.g. `order-42`); reuse it on retry. */
  key: string;
  payload: unknown;
  priority?: number;
  delay_ms?: number;
  max_attempts?: number;
}

export interface SubmitResult {
  id: number;
  created: boolean;
  status: Status;
}

export type ErrorCode =
  | "invalid_request" | "payload_too_large" | "conflict" | "not_found" | "already_finished"
  | "not_dead" | "confirmation_required" | "unavailable" | "internal" | "network" | string;

export class RelayQError extends Error {
  constructor(readonly status: number, readonly code: ErrorCode, message: string) {
    super(`${status} ${code}: ${message}`);
    this.name = "RelayQError";
  }
}

export class WaitTimeoutError extends Error {
  constructor(readonly job: Job | undefined) {
    super("timed out waiting for job");
    this.name = "WaitTimeoutError";
  }
}

const TERMINAL = new Set<Status>(["succeeded", "dead", "cancelled"]);
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

export interface ClientOptions {
  requestTimeoutMs?: number;
  maxRetries?: number;
}

export class Client {
  private readonly requestTimeoutMs: number;
  private readonly maxRetries: number;

  constructor(readonly baseURL = "http://127.0.0.1:8080", opts: ClientOptions = {}) {
    this.baseURL = baseURL.replace(/\/$/, "");
    this.requestTimeoutMs = opts.requestTimeoutMs ?? 10_000;
    this.maxRetries = opts.maxRetries ?? 4;
  }

  private async call<T>(method: string, path: string, body?: unknown): Promise<T> {
    let res: Response;
    try {
      res = await fetch(this.baseURL + path, {
        method,
        headers: { Accept: "application/json", "Content-Type": "application/json" },
        body: body === undefined ? undefined : JSON.stringify(body),
        signal: AbortSignal.timeout(this.requestTimeoutMs),
      });
    } catch (e) {
      throw new RelayQError(0, "network", (e as Error).message);
    }
    const data = (await res.json().catch(() => ({}))) as { error?: { code?: string; message?: string } };
    if (!res.ok) {
      const fallback: Record<number, string> = { 404: "not_found", 413: "payload_too_large", 502: "unavailable", 503: "unavailable", 504: "unavailable" };
      throw new RelayQError(res.status, data.error?.code ?? fallback[res.status] ?? `http_${res.status}`, data.error?.message ?? res.statusText);
    }
    return data as T;
  }

  private static retryable(e: unknown): boolean {
    return e instanceof RelayQError && (e.code === "network" || e.code === "unavailable");
  }

  async submit(req: SubmitRequest): Promise<SubmitResult> {
    for (let attempt = 0; ; attempt++) {
      try {
        return await this.call<SubmitResult>("POST", "/jobs", req);
      } catch (e) {
        if (!Client.retryable(e) || attempt >= this.maxRetries) throw e;
        const base = 100 * 2 ** attempt;
        await sleep(base / 2 + Math.random() * (base / 2));
      }
    }
  }

  get(id: number): Promise<Job> {
    return this.call<Job>("GET", `/jobs/${encodeURIComponent(id)}`);
  }

  /** Cancel a queued job or ask a running one to stop. Finished jobs throw code `already_finished`. */
  cancel(id: number): Promise<{ id: number; status: Status }> {
    return this.call("POST", `/jobs/${encodeURIComponent(id)}/cancel`);
  }

  /** Poll until the job is final; throws WaitTimeoutError after timeoutMs. */
  async wait(id: number, timeoutMs = 30_000): Promise<Job> {
    const deadline = Date.now() + timeoutMs;
    let delay = 100;
    let job: Job | undefined;
    for (;;) {
      try {
        job = await this.get(id);
        if (TERMINAL.has(job.status)) return job;
      } catch (e) {
        if (!Client.retryable(e)) throw e;
      }
      const left = deadline - Date.now();
      if (left <= 0) throw new WaitTimeoutError(job);
      await sleep(Math.min(delay, left));
      delay = Math.min(delay * 2, 2000);
    }
  }
}
