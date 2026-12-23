import { useQueryClient } from "@tanstack/react-query";
import { createContext, useContext, useEffect, useRef, useState, type ReactNode } from "react";
import type { QFEvent, StatsSnapshot } from "./types";

// Live updates over Server-Sent Events.
//
// The server tails its events table and sends `event` frames (id = event ID)
// plus a `stats` snapshot every 2 s. EventSource reconnects by itself and
// sends Last-Event-ID, so the server backfills what was missed; events can
// arrive twice around a reconnect, hence mergeEvents dedupes by ID.

export type LiveState = "connecting" | "live" | "reconnecting";

interface LiveCtx {
  state: LiveState;
  stats: StatsSnapshot | null;
  events: QFEvent[]; // newest first, capped
  lastEventAt: number | null;
}

const Ctx = createContext<LiveCtx>({ state: "connecting", stats: null, events: [], lastEventAt: null });

export const LIVE_EVENT_CAP = 300;

/** Merges incoming events into a newest-first list, deduped by ID, capped. */
export function mergeEvents(list: QFEvent[], incoming: QFEvent[], cap = LIVE_EVENT_CAP): QFEvent[] {
  if (incoming.length === 0) return list;
  const seen = new Set(list.map((e) => e.id));
  const fresh = incoming.filter((e) => {
    if (seen.has(e.id)) return false;
    seen.add(e.id);
    return true;
  });
  if (fresh.length === 0) return list;
  const merged = [...fresh, ...list].sort((a, b) => b.id - a.id);
  return merged.length > cap ? merged.slice(0, cap) : merged;
}

/** Which cached queries an event makes stale. */
export function staleKeys(ev: Pick<QFEvent, "type" | "component">): string[] {
  const t = ev.type;
  const keys = new Set<string>();
  if (t.startsWith("job.")) {
    keys.add("jobs");
    keys.add("job");
    if (t === "job.dead_lettered" || t === "job.retried" || t === "job.replayed" || t === "job.deleted") keys.add("dlq");
  }
  if (t.startsWith("worker") || t === "job.recovered") keys.add("workers");
  if (t.startsWith("queue.")) keys.add("queues");
  if (t.startsWith("schedule.")) keys.add("schedules");
  if (keys.size === 0 && ev.component === "api") keys.add("jobs");
  return [...keys];
}

export function LiveProvider({ children }: { children: ReactNode }) {
  const qc = useQueryClient();
  const [state, setState] = useState<LiveState>("connecting");
  const [stats, setStats] = useState<StatsSnapshot | null>(null);
  const [events, setEvents] = useState<QFEvent[]>([]);
  const [lastEventAt, setLastEventAt] = useState<number | null>(null);

  // Batch event frames and stale keys; flush at most every 400 ms / 1.5 s so
  // a burst of thousands of events costs a handful of renders and refetches.
  const pending = useRef<QFEvent[]>([]);
  const dirty = useRef<Set<string>>(new Set());

  useEffect(() => {
    let es: EventSource | null = null;
    let closed = false;
    let retryTimer: number | undefined;

    const connect = () => {
      es = new EventSource("/api/v1/stream");
      es.onopen = () => setState("live");
      es.onerror = () => {
        // EventSource retries on its own unless the server refused outright.
        setState("reconnecting");
        if (es && es.readyState === EventSource.CLOSED && !closed) {
          es.close();
          retryTimer = window.setTimeout(connect, 3000);
        }
      };
      es.addEventListener("stats", (e) => {
        try {
          setStats(JSON.parse((e as MessageEvent).data));
          setState("live");
        } catch {
          /* ignore malformed frame */
        }
      });
      es.addEventListener("event", (e) => {
        try {
          const ev = JSON.parse((e as MessageEvent).data) as QFEvent;
          pending.current.push(ev);
          for (const k of staleKeys(ev)) dirty.current.add(k);
        } catch {
          /* ignore */
        }
      });
    };
    connect();

    const flushEvents = window.setInterval(() => {
      if (pending.current.length === 0) return;
      const batch = pending.current;
      pending.current = [];
      setEvents((list) => mergeEvents(list, batch));
      setLastEventAt(Date.now());
    }, 400);

    const flushQueries = window.setInterval(() => {
      if (dirty.current.size === 0) return;
      const keys = [...dirty.current];
      dirty.current.clear();
      for (const k of keys) void qc.invalidateQueries({ queryKey: [k] });
    }, 1500);

    return () => {
      closed = true;
      es?.close();
      window.clearTimeout(retryTimer);
      window.clearInterval(flushEvents);
      window.clearInterval(flushQueries);
    };
  }, [qc]);

  return <Ctx.Provider value={{ state, stats, events, lastEventAt }}>{children}</Ctx.Provider>;
}

export function useLive(): LiveCtx {
  return useContext(Ctx);
}
