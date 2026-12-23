import { useMutation, useQuery, useQueryClient } from "@tanstack/react-query";
import { useCallback } from "react";
import { useSearchParams } from "react-router";
import { toast } from "sonner";
import { api, errorMessage } from "./api";
import type { RangeKey } from "./types";

export const RANGES: { value: RangeKey; label: string }[] = [
  { value: "15m", label: "15 min" },
  { value: "1h", label: "1 hour" },
  { value: "6h", label: "6 hours" },
  { value: "24h", label: "24 hours" },
  { value: "7d", label: "7 days" },
];

export const RANGE_HOURS: Record<RangeKey, number> = { "5m": 1 / 12, "15m": 0.25, "1h": 1, "6h": 6, "24h": 24, "7d": 168 };

/** A URL search param as state, so filters survive reloads and links. */
export function useParamState(key: string, fallback = ""): [string, (v: string) => void] {
  const [params, setParams] = useSearchParams();
  const value = params.get(key) ?? fallback;
  const set = useCallback(
    (v: string) => {
      setParams(
        (p) => {
          const next = new URLSearchParams(p);
          if (v === "" || v === fallback) next.delete(key);
          else next.set(key, v);
          if (key !== "offset") next.delete("offset");
          return next;
        },
        { replace: true },
      );
    },
    [key, fallback, setParams],
  );
  return [value, set];
}

export function useRange(): [RangeKey, (r: RangeKey) => void] {
  const [v, set] = useParamState("range", "1h");
  const valid = RANGES.some((r) => r.value === v) ? (v as RangeKey) : "1h";
  return [valid, set as (r: RangeKey) => void];
}

export function useQueueList() {
  return useQuery({ queryKey: ["queues"], queryFn: api.queues, select: (d) => d.queues, refetchInterval: 5000 });
}

export function useSystemStatus() {
  return useQuery({ queryKey: ["status"], queryFn: api.status, staleTime: 30000 });
}

/**
 * A mutation that toasts its outcome and refreshes the given query keys.
 * `success` names the result in the action's own words ("Job retried").
 */
export function useAction<TArgs, TResult>(
  fn: (args: TArgs) => Promise<TResult>,
  opts: { success: string | ((r: TResult) => string); invalidate?: string[]; onSuccess?: (r: TResult) => void },
) {
  const qc = useQueryClient();
  return useMutation({
    mutationFn: fn,
    onSuccess: (r) => {
      toast.success(typeof opts.success === "function" ? opts.success(r) : opts.success);
      for (const k of opts.invalidate ?? []) void qc.invalidateQueries({ queryKey: [k] });
      opts.onSuccess?.(r);
    },
    onError: (e) => toast.error(errorMessage(e)),
  });
}
