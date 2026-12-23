// Mirrors the Go API's JSON (backend/internal/domain, api, metrics).

export type JobStatus =
  | "CREATED"
  | "SCHEDULED"
  | "QUEUED"
  | "PROCESSING"
  | "RETRYING"
  | "COMPLETED"
  | "FAILED"
  | "CANCELLED"
  | "DEAD_LETTER";

export const JOB_STATUSES: JobStatus[] = [
  "QUEUED",
  "SCHEDULED",
  "PROCESSING",
  "RETRYING",
  "COMPLETED",
  "FAILED",
  "DEAD_LETTER",
  "CANCELLED",
];

export const TERMINAL: JobStatus[] = ["COMPLETED", "FAILED", "CANCELLED", "DEAD_LETTER"];

export type Priority = "critical" | "high" | "normal" | "low";
export const PRIORITIES: Priority[] = ["critical", "high", "normal", "low"];

export type RetryStrategy = "fixed" | "exponential" | "exponential_jitter";
export type PriorityPolicy = "strict" | "aging" | "weighted";

export interface Job {
  id: string;
  queue_id: string;
  queue: string;
  name: string;
  type: string;
  payload: unknown;
  priority: Priority;
  status: JobStatus;
  max_attempts: number;
  attempts: number;
  attempt_budget: number;
  timeout_seconds: number;
  retry_strategy: RetryStrategy;
  retry_base_delay_ms: number;
  dead_letter: boolean;
  idempotency_key?: string;
  run_at: string;
  enqueued_at: string;
  created_at: string;
  updated_at: string;
  started_at?: string;
  completed_at?: string;
  worker_id?: string;
  lease_expires_at?: string;
  cancel_requested: boolean;
  last_error?: string;
  result?: unknown;
  replay_of?: string;
  schedule_id?: string;
  duration_ms?: number;
}

export interface JobPage {
  jobs: Job[];
  total: number;
  limit: number;
  offset: number;
}

export type AttemptStatus = "RUNNING" | "SUCCEEDED" | "FAILED" | "TIMED_OUT" | "CANCELLED" | "ABANDONED";

export interface Attempt {
  id: number;
  job_id: string;
  attempt: number;
  worker_id: string;
  status: AttemptStatus;
  started_at: string;
  finished_at?: string;
  duration_ms?: number;
  error_message?: string;
  error_stack?: string;
}

export interface WorkerAttempt extends Attempt {
  job_name: string;
  job_type: string;
  queue: string;
}

export type Severity = "debug" | "info" | "warn" | "error";

export interface QFEvent {
  id: number;
  time: string;
  severity: Severity;
  component: string;
  type: string;
  message: string;
  job_id?: string;
  worker_id?: string;
  queue_id?: string;
  metadata?: Record<string, unknown>;
}

export interface QueueStats {
  pending: number;
  queued: number;
  scheduled: number;
  retrying: number;
  processing: number;
  completed: number;
  failed: number;
  cancelled: number;
  total: number;
}

export interface Queue {
  id: string;
  name: string;
  description: string;
  status: "ACTIVE" | "PAUSED";
  priority_policy: PriorityPolicy;
  max_concurrency: number;
  rate_limit_per_sec: number;
  max_depth: number;
  created_at: string;
  updated_at: string;
  stats?: QueueStats;
}

export type WorkerStatus = "ONLINE" | "BUSY" | "IDLE" | "DEGRADED" | "OFFLINE";

export interface Worker {
  id: string;
  hostname: string;
  pid: number;
  mode: "embedded" | "standalone";
  status: WorkerStatus;
  concurrency: number;
  active_jobs: number;
  jobs_completed: number;
  jobs_failed: number;
  last_heartbeat: string;
  started_at: string;
  stopped_at?: string;
  cpu_percent: number;
  mem_bytes: number;
  goroutines: number;
  utilisation: number;
  local: boolean;
  retiring?: boolean;
  crashed?: boolean;
}

export interface WorkersResponse {
  workers: Worker[];
  pool?: { embedded: boolean; workers: number; concurrency: number };
}

export interface Schedule {
  id: string;
  name: string;
  queue_id: string;
  queue: string;
  job_type: string;
  payload: unknown;
  priority: Priority;
  max_attempts: number;
  timeout_seconds: number;
  cron_expression: string;
  timezone: string;
  enabled: boolean;
  next_run_at?: string;
  last_run_at?: string;
  last_job_id?: string;
  last_error?: string;
  fire_count: number;
  created_at: string;
  updated_at: string;
  description?: string;
}

export interface SchedulePreview {
  description: string;
  next_runs: string[];
}

export type FailureCategory =
  | "timeout"
  | "worker_lost"
  | "panic"
  | "no_handler"
  | "unrecoverable"
  | "retries_exhausted"
  | "error"
  | "cancelled";

export interface DLQJob extends Job {
  last_attempt?: Attempt;
  failure_category: FailureCategory;
}

export interface Count {
  key: string;
  count: number;
}

export interface BulkResult {
  id: string;
  ok: boolean;
  new_id?: string;
  status?: string;
  error?: string;
}

export interface BulkResponse {
  action: string;
  succeeded: number;
  failed: number;
  results: BulkResult[];
}

// ---- analytics ----

export type RangeKey = "5m" | "15m" | "1h" | "6h" | "24h" | "7d";

export interface PeriodStats {
  created: number;
  succeeded: number;
  failed: number;
  success_rate: number;
  throughput_per_min: number;
  avg_duration_ms: number;
  p95_duration_ms: number;
  avg_wait_ms: number;
}

export interface WorkerSummary {
  total: number;
  busy: number;
  degraded: number;
  slots: number;
  slots_busy: number;
  utilisation: number;
}

export interface Overview {
  range: string;
  counts: Partial<Record<JobStatus, number>>;
  total: number;
  pending: number;
  current: PeriodStats;
  previous: PeriodStats;
  workers: WorkerSummary;
  truncated: boolean;
}

export interface ThroughputPoint {
  time: string;
  created: number;
  completed: number;
  failed: number;
  retried: number;
}

export interface Throughput {
  range: string;
  bucket_seconds: number;
  points: ThroughputPoint[];
  totals: ThroughputPoint;
  truncated: boolean;
}

export interface Percentiles {
  count: number;
  avg: number;
  p50: number;
  p95: number;
  p99: number;
  max: number;
}

export interface LatencyPoint extends Percentiles {
  time: string;
}

export interface Latency {
  range: string;
  execution: Percentiles;
  points: LatencyPoint[];
  by_type: Record<string, Percentiles>;
  wait: Percentiles;
  wait_points: LatencyPoint[];
  wait_by_priority: Record<string, Percentiles>;
  truncated: boolean;
}

export interface UtilPoint {
  time: string;
  workers: number;
  workers_busy: number;
  slots: number;
  slots_busy: number;
  utilisation: number;
}

export interface WorkerStat extends Worker {
  window_succeeded: number;
  window_failed: number;
  window_avg_duration_ms: number;
  window_busy_ms: number;
}

export interface WorkersReport {
  range: string;
  summary: WorkerSummary;
  workers: WorkerStat[] | null;
  timeline: UtilPoint[] | null;
}

export interface Failures {
  range: string;
  total: number;
  attempts: number;
  failure_rate: number;
  by_category: Count[];
  by_type: Count[];
  by_queue: Count[];
  top_errors: Count[];
  dead_letter: { total: number; by_category: Count[]; by_type: Count[] };
  truncated: boolean;
}

export interface DepthPoint {
  time: string;
  pending: number;
  processing: number;
}

export interface QueueDepth {
  range: string;
  queue_id: string;
  points: DepthPoint[] | null;
  current: DepthPoint;
}

export interface PriorityRow {
  priority: Priority;
  created: number;
  buffered: number;
  wait: Percentiles;
  succeeded: number;
}

export interface Priorities {
  range: string;
  rows: PriorityRow[];
}

export interface WorkerSample {
  time: string;
  worker_id: string;
  status: WorkerStatus;
  active_jobs: number;
  concurrency: number;
  cpu_percent: number;
  mem_bytes: number;
}

export interface WorkerMetrics {
  worker: Worker;
  range: string;
  samples: WorkerSample[] | null;
  throughput: Throughput;
  execution: Percentiles;
  by_type: Record<string, Percentiles>;
}

// ---- live ----

export interface StatsSnapshot {
  time: string;
  counts: Partial<Record<JobStatus, number>>;
  pending: number;
  queues: Record<string, QueueStats>;
  workers: { live: number; busy: number; degraded: number; slots: number; slots_busy: number };
  chaos: Chaos;
  dispatcher?: { buffered: number; in_flight: number };
}

export interface Chaos {
  extra_latency_ms: number;
  failure_rate: number;
}

export interface Preset {
  name: string;
  description: string;
}

export interface SystemStatus {
  status: string;
  version: string;
  started_at: string;
  uptime_seconds: number;
  database: { engine: string; ok: boolean };
  jobs: { total: number; by_status: Partial<Record<JobStatus, number>> };
  queues: { total: number; paused: number };
  engine?: {
    embedded: boolean;
    workers: number;
    concurrency: number;
    lease_ttl: string;
    heartbeat_interval: string;
    aging_interval: string;
  };
  handler_types: string[];
}
