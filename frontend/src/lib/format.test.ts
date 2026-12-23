import { describe, expect, it } from "vitest";
import { bytes, compact, delta, duration, durationShort, per, relative, shortId } from "./format";

describe("format", () => {
  it("compacts only at 10,000 and above", () => {
    expect(compact(1284)).toBe("1,284");
    expect(compact(12900)).toBe("12.9K");
    expect(compact(4_200_000)).toBe("4.2M");
    expect(compact(undefined)).toBe("–");
  });

  it("formats durations at a readable precision", () => {
    expect(duration(840)).toBe("840 ms");
    expect(duration(2400)).toBe("2.4 s");
    expect(duration(42_000)).toBe("42 s");
    expect(duration(185_000)).toBe("3 m 05 s");
    expect(duration(3_720_000)).toBe("1 h 02 m");
    expect(duration(null)).toBe("–");
  });

  it("describes relative times in both directions", () => {
    const now = Date.parse("2026-01-01T12:00:00Z");
    expect(relative("2026-01-01T11:59:58Z", now)).toBe("just now");
    expect(relative("2026-01-01T11:59:30Z", now)).toBe("30 s ago");
    expect(relative("2026-01-01T12:03:00Z", now)).toBe("in 3 m");
    expect(relative("2026-01-01T09:00:00Z", now)).toBe("3 h ago");
    expect(relative(undefined, now)).toBe("–");
  });

  it("tones deltas by whether up is good", () => {
    expect(delta(110, 100, true)).toEqual({ label: "+10%", tone: "good" });
    expect(delta(110, 100, false)).toEqual({ label: "+10%", tone: "bad" });
    expect(delta(97, 100, true)).toEqual({ label: "−3.0%", tone: "bad" });
    expect(delta(100.2, 100, true)).toEqual({ label: "no change", tone: "flat" });
    expect(delta(5, 0, true)).toBeNull();
  });

  it("shortens long IDs and sizes bytes", () => {
    expect(shortId("job_01MAGQF7791XB2D3C0WP4MKKQG")).toBe("job_01MAG…4MKKQG");
    expect(shortId("worker-1")).toBe("worker-1");
    expect(bytes(1536)).toBe("1.5 KB");
    expect(bytes(52_428_800)).toBe("50 MB");
  });
});

describe("axis and bucket labels", () => {
  it("uses one unit on axes", () => {
    expect(durationShort(820)).toBe("820 ms");
    expect(durationShort(9500)).toBe("9.5 s");
    expect(durationShort(2_000_000)).toBe("33 m");
    expect(durationShort(7_560_000)).toBe("2.1 h");
  });
  it("names bucket widths in prose", () => {
    expect(per(60)).toBe("minute");
    expect(per(10)).toBe("10 seconds");
    expect(per(300)).toBe("5 minutes");
    expect(per(3600)).toBe("hour");
  });
});
