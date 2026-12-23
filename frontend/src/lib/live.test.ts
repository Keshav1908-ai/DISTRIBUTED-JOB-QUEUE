import { describe, expect, it } from "vitest";
import { mergeEvents, staleKeys } from "./live";
import type { QFEvent } from "./types";

const ev = (id: number, type = "job.completed", component = "worker"): QFEvent => ({
  id,
  time: "2026-01-01T00:00:00Z",
  severity: "info",
  component,
  type,
  message: `e${id}`,
});

describe("mergeEvents", () => {
  it("dedupes by ID and keeps newest first", () => {
    const list = [ev(5), ev(4)];
    const out = mergeEvents(list, [ev(6), ev(5), ev(7), ev(7)]);
    expect(out.map((e) => e.id)).toEqual([7, 6, 5, 4]);
  });

  it("returns the same list when nothing is new (no re-render)", () => {
    const list = [ev(2), ev(1)];
    expect(mergeEvents(list, [ev(1)])).toBe(list);
    expect(mergeEvents(list, [])).toBe(list);
  });

  it("caps the list", () => {
    const many = Array.from({ length: 10 }, (_, i) => ev(i + 1));
    expect(mergeEvents([], many, 3).map((e) => e.id)).toEqual([10, 9, 8]);
  });

  it("backfill after a reconnect does not duplicate", () => {
    const seen = mergeEvents([], [ev(1), ev(2), ev(3)]);
    const replayed = mergeEvents(seen, [ev(2), ev(3), ev(4)]);
    expect(replayed.map((e) => e.id)).toEqual([4, 3, 2, 1]);
  });
});

describe("staleKeys", () => {
  it("maps events to the views they change", () => {
    expect(staleKeys(ev(1, "job.completed"))).toEqual(expect.arrayContaining(["jobs", "job"]));
    expect(staleKeys(ev(1, "job.dead_lettered"))).toContain("dlq");
    expect(staleKeys(ev(1, "job.recovered"))).toContain("workers");
    expect(staleKeys(ev(1, "worker.offline", "monitor"))).toEqual(["workers"]);
    expect(staleKeys(ev(1, "queue.paused", "api"))).toEqual(["queues"]);
    expect(staleKeys(ev(1, "schedule.fired", "scheduler"))).toEqual(["schedules"]);
  });
});
