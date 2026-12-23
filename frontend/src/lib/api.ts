import type {
  BulkResponse,
  Chaos,
  DLQJob,
  Count,
  Failures,
  Job,
  JobPage,
  Attempt,
  Latency,
  Overview,
  Preset,
  Priorities,
  QFEvent,
  Queue,
  QueueDepth,
  RangeKey,
  Schedule,
  SchedulePreview,
  SystemStatus,
  Throughput,
  WorkerAttempt,
  WorkerMetrics,
  WorkersReport,
  WorkersResponse,
  Worker,
} from "./types";

/** An API failure, carrying the server's error envelope. */
export class ApiError extends Error {
  status: number;
  code: string;
  field?: string;
  requestId?: string;
  retryAfter?: number;

  constructor(status: number, code: string, message: string, field?: string, requestId?: string, retryAfter?: number) {
    super(message);
    this.name = "ApiError";
    this.status = status;
    this.code = code;
    this.field = field;
    this.requestId = requestId;
    this.retryAfter = retryAfter;
  }
}

/** Builds an ApiError from a response status, its JSON body and headers. */
export function toApiError(status: number, body: unknown, retryAfterHeader?: string | null): ApiError {
  const env = (body as { error?: { code?: string; message?: string; field?: string; request_id?: string } } | null)?.error;
  const retryAfter = retryAfterHeader ? Number(retryAfterHeader) : undefined;
  if (env?.code) {
    const msg = env.field ? `${env.field}: ${env.message ?? ""}` : (env.message ?? env.code);
    return new ApiError(status, env.code, msg, env.field, env.request_id, Number.isFinite(retryAfter) ? retryAfter : undefined);
  }
  if (status === 0) return new ApiError(0, "network", "Can't reach the QueueFlow server. Is it running on port 8080?");
  return new ApiError(status, "http_" + status, `The server answered HTTP ${status}.`);
}

/** Human message for any error thrown by the client. */
export function errorMessage(err: unknown): string {
  if (err instanceof ApiError) {
    if (err.code === "backpressure") return "The queue is full. New jobs are refused until it drains.";
    if (err.code === "rate_limited") return "Too many requests. Wait a moment and try again.";
    return err.message;
  }
  if (err instanceof Error) return err.message;
  return String(err);
}

type Query = Record<string, string | number | boolean | undefined | null | string[]>;

function qs(q?: Query): string {
  if (!q) return "";
  const p = new URLSearchParams();
  for (const [k, v] of Object.entries(q)) {
    if (v === undefined || v === null || v === "") continue;
    if (Array.isArray(v)) {
      if (v.length) p.set(k, v.join(","));
    } else p.set(k, String(v));
  }
  const s = p.toString();
  return s ? "?" + s : "";
}

async function request<T>(method: string, path: string, body?: unknown, query?: Query): Promise<T> {
  let res: Response;
  try {
    res = await fetch("/api/v1" + path + qs(query), {
      method,
      headers: body !== undefined ? { "Content-Type": "application/json" } : undefined,
      body: body !== undefined ? JSON.stringify(body) : undefined,
    });
  } catch {
    throw toApiError(0, null);
  }
  if (res.status === 204) return undefined as T;
  const text = await res.text();
  let data: unknown = null;
  if (text) {
    try {
      data = JSON.parse(text);
    } catch {
      data = null;
    }
  }
  if (!res.ok) throw toApiError(res.status, data, res.headers.get("Retry-After"));
  return data as T;
}

const get = <T>(path: string, query?: Query) => request<T>("GET", path, undefined, query);
const post = <T>(path: string, body?: unknown) => request<T>("POST", path, body ?? {});
const send = <T>(method: string, path: string, body?: unknown) => request<T>(method, path, body);

export interface JobQuery {
  status?: string[];
  priority?: string[];
  queue?: string;
  type?: string;
  worker?: string;
  q?: string;
  sort?: string;
  order?: "asc" | "desc";
  limit?: number;
  offset?: number;
  category?: string;
}

export interface SubmitJob {
  name: string;
  type: string;
  queue?: string;
  payload?: unknown;
  priority?: string;
  max_retries?: number;
  timeout?: number;
  delay_seconds?: number;
  idempotency_key?: string;
  retry?: { strategy?: string; base_delay_ms?: number };
}

export interface QueueInput {
  name?: string;
  description?: string;
  priority_policy?: string;
  max_concurrency?: number;
  rate_limit_per_sec?: number;
  max_depth?: number;
}

export interface ScheduleInput {
  name?: string;
  queue?: string;
  job_type?: string;
  payload?: unknown;
  priority?: string;
  max_retries?: number;
  timeout?: number;
  cron_expression?: string;
  timezone?: string;
  enabled?: boolean;
}

export const api = {
  status: () => get<SystemStatus>("/system/status"),

  jobs: (q: JobQuery) => get<JobPage>("/jobs", q as Query),
  job: (id: string) => get<Job>(`/jobs/${encodeURIComponent(id)}`),
  jobEvents: (id: string) => get<{ events: QFEvent[] }>(`/jobs/${encodeURIComponent(id)}/events`),
  jobAttempts: (id: string) => get<{ attempts: Attempt[] }>(`/jobs/${encodeURIComponent(id)}/attempts`),
  submitJob: (body: SubmitJob) => post<Job>("/jobs", body),
  cancelJob: (id: string) => post<Job>(`/jobs/${encodeURIComponent(id)}/cancel`),
  retryJob: (id: string) => post<Job>(`/jobs/${encodeURIComponent(id)}/retry`),
  replayJob: (id: string) => post<Job>(`/jobs/${encodeURIComponent(id)}/replay`),
  deleteJob: (id: string) => send<void>("DELETE", `/jobs/${encodeURIComponent(id)}`),
  bulkJobs: (action: string, ids: string[]) => post<BulkResponse>("/jobs/bulk", { action, ids }),

  queues: () => get<{ queues: Queue[] }>("/queues"),
  createQueue: (body: QueueInput) => post<Queue>("/queues", body),
  updateQueue: (id: string, body: QueueInput) => send<Queue>("PATCH", `/queues/${encodeURIComponent(id)}`, body),
  pauseQueue: (id: string) => post<Queue>(`/queues/${encodeURIComponent(id)}/pause`),
  resumeQueue: (id: string) => post<Queue>(`/queues/${encodeURIComponent(id)}/resume`),
  deleteQueue: (id: string, force: boolean) =>
    request<void>("DELETE", `/queues/${encodeURIComponent(id)}`, undefined, { force: force || undefined }),

  workers: (includeOffline: boolean) => get<WorkersResponse>("/workers", { include_offline: includeOffline || undefined }),
  worker: (id: string) => get<{ worker: Worker; current_jobs: Job[] }>(`/workers/${encodeURIComponent(id)}`),
  workerJobs: (id: string, limit = 50) => get<{ attempts: WorkerAttempt[] }>(`/workers/${encodeURIComponent(id)}/jobs`, { limit }),
  workerMetrics: (id: string, range: RangeKey) => get<WorkerMetrics>(`/workers/${encodeURIComponent(id)}/metrics`, { range }),
  scaleWorkers: (workers: number) => send<{ workers: number }>("PUT", "/workers/scale", { workers }),
  crashWorker: (id: string) => post<{ worker_id: string }>(`/workers/${encodeURIComponent(id)}/crash`),

  dlq: (q: JobQuery) => get<{ jobs: DLQJob[]; total: number; limit: number; offset: number }>("/dlq", q as Query),
  dlqSummary: () => get<{ total: number; by_category: Count[]; by_type: Count[]; by_queue: Count[] }>("/dlq/summary"),
  dlqBulk: (action: string, ids: string[], all = false) => post<BulkResponse>("/dlq/bulk", all ? { action, all } : { action, ids }),

  schedules: () => get<{ schedules: Schedule[] }>("/schedules"),
  schedule: (id: string) =>
    get<{ schedule: Schedule; recent_jobs: Job[]; total_jobs: number; next_runs: string[] | null }>(
      `/schedules/${encodeURIComponent(id)}`,
    ),
  createSchedule: (body: ScheduleInput) => post<Schedule>("/schedules", body),
  updateSchedule: (id: string, body: ScheduleInput) => send<Schedule>("PATCH", `/schedules/${encodeURIComponent(id)}`, body),
  setScheduleEnabled: (id: string, on: boolean) =>
    post<Schedule>(`/schedules/${encodeURIComponent(id)}/${on ? "enable" : "disable"}`),
  triggerSchedule: (id: string) => post<Job>(`/schedules/${encodeURIComponent(id)}/trigger`),
  deleteSchedule: (id: string) => send<void>("DELETE", `/schedules/${encodeURIComponent(id)}`),
  previewSchedule: (cron_expression: string, timezone: string) =>
    post<SchedulePreview>("/schedules/preview", { cron_expression, timezone }),

  overview: (range: RangeKey) => get<Overview>("/analytics/overview", { range }),
  throughput: (range: RangeKey, f: AnalyticsFilter = {}) => get<Throughput>("/analytics/throughput", { range, ...f }),
  latency: (range: RangeKey, f: AnalyticsFilter = {}) => get<Latency>("/analytics/latency", { range, ...f }),
  workersReport: (range: RangeKey) => get<WorkersReport>("/analytics/workers", { range }),
  failures: (range: RangeKey, f: AnalyticsFilter = {}) => get<Failures>("/analytics/failures", { range, ...f }),
  queueDepth: (range: RangeKey, queue?: string) => get<QueueDepth>("/analytics/queue-depth", { range, queue }),
  priorities: (range: RangeKey) => get<Priorities>("/analytics/priorities", { range }),

  events: (q: EventQuery) => get<{ events: QFEvent[]; next_before_id?: number }>("/events", q as Query),

  chaos: () => get<Chaos>("/chaos/settings"),
  setChaos: (c: Chaos) => send<Chaos>("PUT", "/chaos/settings", c),
  stallDB: (duration_ms: number) => post<{ stalled_for_ms: number }>("/chaos/stall-db", { duration_ms }),
  presets: () => get<{ presets: Preset[] }>("/demo/presets"),
  runWorkload: (body: { preset: string; count: number; priority?: string; queue?: string }) =>
    post<{ preset: string; submitted: number; rejected: number; duration_ms: number; backpressure: boolean; first_error?: string }>(
      "/demo/workload",
      body,
    ),
};

export interface AnalyticsFilter {
  queue?: string;
  type?: string;
  worker?: string;
}

export interface EventQuery {
  severity?: string[];
  component?: string;
  type?: string;
  q?: string;
  job_id?: string;
  worker_id?: string;
  before_id?: number;
  limit?: number;
}
