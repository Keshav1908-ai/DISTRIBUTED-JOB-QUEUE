// Formatting helpers. Pure functions (unit-tested in format.test.ts).

const compactFmt = new Intl.NumberFormat("en", { notation: "compact", maximumFractionDigits: 1 });
const intFmt = new Intl.NumberFormat("en");

/** 1,284 below 10,000; 12.9K / 4.2M above. */
export function compact(n: number | null | undefined): string {
  if (n == null || !Number.isFinite(n)) return "–";
  return Math.abs(n) < 10000 ? intFmt.format(Math.round(n)) : compactFmt.format(n);
}

export function int(n: number | null | undefined): string {
  if (n == null || !Number.isFinite(n)) return "–";
  return intFmt.format(Math.round(n));
}

/** Milliseconds as a short duration: 840 ms, 2.4 s, 3 m 05 s, 1 h 02 m. */
export function duration(ms: number | null | undefined): string {
  if (ms == null || !Number.isFinite(ms)) return "–";
  if (ms < 1000) return `${Math.round(ms)} ms`;
  const s = ms / 1000;
  if (s < 60) return `${s < 10 ? s.toFixed(1) : Math.round(s)} s`;
  const m = Math.floor(s / 60);
  if (m < 60) return `${m} m ${String(Math.floor(s % 60)).padStart(2, "0")} s`;
  const h = Math.floor(m / 60);
  return `${h} h ${String(m % 60).padStart(2, "0")} m`;
}

/** One unit, for axis ticks: "820 ms", "9.5 s", "33 m", "2.1 h". */
export function durationShort(ms: number | null | undefined): string {
  if (ms == null || !Number.isFinite(ms)) return "–";
  const one = (v: number, u: string) => `${v < 10 && v % 1 !== 0 ? v.toFixed(1) : Math.round(v)} ${u}`;
  if (ms < 1000) return `${Math.round(ms)} ms`;
  if (ms < 60_000) return one(ms / 1000, "s");
  if (ms < 3_600_000) return one(ms / 60_000, "m");
  if (ms < 86_400_000) return one(ms / 3_600_000, "h");
  return one(ms / 86_400_000, "d");
}

/** A bucket width as prose: "10 seconds", "minute", "5 minutes", "hour". */
export function per(seconds: number): string {
  const unit = (n: number, u: string) => (n === 1 ? u : `${n} ${u}s`);
  if (seconds % 3600 === 0) return unit(seconds / 3600, "hour");
  if (seconds % 60 === 0) return unit(seconds / 60, "minute");
  return unit(seconds, "second");
}

/** "just now", "12 s ago", "in 3 m", "2 h ago", "3 d ago". */
export function relative(iso: string | undefined | null, now: number = Date.now()): string {
  if (!iso) return "–";
  const t = Date.parse(iso);
  if (Number.isNaN(t)) return "–";
  const diff = t - now;
  const a = Math.abs(diff) / 1000;
  let v: string;
  if (a < 5) return "just now";
  if (a < 60) v = `${Math.round(a)} s`;
  else if (a < 3600) v = `${Math.round(a / 60)} m`;
  else if (a < 86400) v = `${Math.round(a / 3600)} h`;
  else v = `${Math.round(a / 86400)} d`;
  return diff < 0 ? `${v} ago` : `in ${v}`;
}

const timeFmt = new Intl.DateTimeFormat(undefined, { hour: "2-digit", minute: "2-digit", second: "2-digit" });
const dateTimeFmt = new Intl.DateTimeFormat(undefined, {
  month: "short",
  day: "numeric",
  hour: "2-digit",
  minute: "2-digit",
  second: "2-digit",
});
const axisFmtShort = new Intl.DateTimeFormat(undefined, { hour: "2-digit", minute: "2-digit" });
const axisFmtDay = new Intl.DateTimeFormat(undefined, { month: "short", day: "numeric" });

export function clock(iso: string | undefined | null): string {
  if (!iso) return "–";
  return timeFmt.format(new Date(iso));
}

export function dateTime(iso: string | undefined | null): string {
  if (!iso) return "–";
  return dateTimeFmt.format(new Date(iso));
}

/** Axis tick label suited to the range span. */
export function axisTime(iso: string, spanHours: number): string {
  const d = new Date(iso);
  return spanHours > 48 ? axisFmtDay.format(d) : axisFmtShort.format(d);
}

export function bytes(n: number | null | undefined): string {
  if (n == null || !Number.isFinite(n) || n <= 0) return "–";
  const u = ["B", "KB", "MB", "GB"];
  let i = 0;
  let v = n;
  while (v >= 1024 && i < u.length - 1) {
    v /= 1024;
    i++;
  }
  return `${v < 10 && i > 0 ? v.toFixed(1) : Math.round(v)} ${u[i]}`;
}

export function percent(n: number | null | undefined, digits = 0): string {
  if (n == null || !Number.isFinite(n)) return "–";
  return `${n.toFixed(digits)}%`;
}

/**
 * Change vs the previous period. Returns null when there is no baseline.
 * `upIsGood` decides the tone; a change under 0.5% is "flat".
 */
export function delta(
  current: number,
  previous: number,
  upIsGood: boolean,
): { label: string; tone: "good" | "bad" | "flat" } | null {
  if (!Number.isFinite(current) || !Number.isFinite(previous) || previous === 0) return null;
  const pct = ((current - previous) / Math.abs(previous)) * 100;
  if (Math.abs(pct) < 0.5) return { label: "no change", tone: "flat" };
  const up = pct > 0;
  const label = `${up ? "+" : "−"}${Math.abs(pct) >= 10 ? Math.round(Math.abs(pct)) : Math.abs(pct).toFixed(1)}%`;
  return { label, tone: up === upIsGood ? "good" : "bad" };
}

/** Pretty-print a JSON value for display. */
export function prettyJSON(v: unknown): string {
  if (v === undefined || v === null) return "";
  try {
    return JSON.stringify(v, null, 2);
  } catch {
    return String(v);
  }
}

/** Short form of a ULID-style ID for dense tables: job_01MAG…4MKKQG. */
export function shortId(id: string | undefined): string {
  if (!id) return "–";
  const i = id.indexOf("_");
  const body = i >= 0 ? id.slice(i + 1) : id;
  if (body.length <= 12) return id;
  return `${i >= 0 ? id.slice(0, i + 1) : ""}${body.slice(0, 5)}…${body.slice(-6)}`;
}

export const CATEGORY_LABEL: Record<string, string> = {
  timeout: "Timed out",
  worker_lost: "Worker lost",
  panic: "Handler panic",
  no_handler: "No handler",
  unrecoverable: "Unrecoverable",
  retries_exhausted: "Retries exhausted",
  error: "Error",
  cancelled: "Cancelled",
};

export function categoryLabel(key: string): string {
  return CATEGORY_LABEL[key] ?? key;
}
