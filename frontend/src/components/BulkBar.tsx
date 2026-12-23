import { useQueryClient } from "@tanstack/react-query";
import { motion } from "motion/react";
import { useCallback, useEffect, useMemo, useState } from "react";
import { toast } from "sonner";
import { errorMessage } from "@/lib/api";
import type { BulkResponse } from "@/lib/types";
import { Button } from "./ui/button";
import { ConfirmDialog } from "./ui/dialog";

export interface Selection {
  ids: string[];
  has: (id: string) => boolean;
  toggle: (id: string) => void;
  toggleAll: () => void;
  clear: () => void;
  all: boolean;
}

/** Row selection over the currently visible IDs. */
export function useSelection(visible: string[]): Selection {
  const [picked, setPicked] = useState<Set<string>>(new Set());
  const key = visible.join(",");
  // Drop selections that scrolled out of view (page or filter change).
  useEffect(() => {
    setPicked((p) => {
      const vis = new Set(key ? key.split(",") : []);
      const next = new Set([...p].filter((id) => vis.has(id)));
      return next.size === p.size ? p : next;
    });
  }, [key]);
  const all = visible.length > 0 && visible.every((id) => picked.has(id));
  const toggle = useCallback(
    (id: string) =>
      setPicked((p) => {
        const n = new Set(p);
        if (n.has(id)) n.delete(id);
        else n.add(id);
        return n;
      }),
    [],
  );
  return useMemo(
    () => ({
      ids: [...picked],
      has: (id: string) => picked.has(id),
      toggle,
      toggleAll: () => setPicked(all ? new Set() : new Set(visible)),
      clear: () => setPicked(new Set()),
      all,
    }),
    [picked, all, key, toggle],
  );
}

const PAST: Record<string, string> = { retry: "retried", replay: "replayed", cancel: "cancelled", delete: "deleted" };

/** Bulk actions for selected rows; destructive ones ask first. */
export function BulkBar({
  selection,
  actions,
  run,
  invalidate,
}: {
  selection: Selection;
  actions: { action: string; label: string; confirm?: boolean }[];
  run: (action: string, ids: string[]) => Promise<BulkResponse>;
  invalidate: string[];
}) {
  const qc = useQueryClient();
  const [busy, setBusy] = useState(false);
  const [confirm, setConfirm] = useState<{ action: string; label: string } | null>(null);
  const n = selection.ids.length;

  const exec = async (action: string) => {
    setBusy(true);
    try {
      const r = await run(action, selection.ids);
      const verb = PAST[action] ?? action;
      if (r.failed === 0) toast.success(`${r.succeeded} job${r.succeeded === 1 ? "" : "s"} ${verb}`);
      else {
        const why = r.results.find((x) => !x.ok)?.error;
        toast.warning(`${r.succeeded} ${verb}, ${r.failed} skipped${why ? `: ${why}` : ""}`);
      }
      selection.clear();
      for (const k of invalidate) void qc.invalidateQueries({ queryKey: [k] });
    } catch (e) {
      toast.error(errorMessage(e));
    } finally {
      setBusy(false);
      setConfirm(null);
    }
  };

  if (n === 0) return <div className="h-2" />;
  return (
    <motion.div
      initial={{ opacity: 0, y: -4 }}
      animate={{ opacity: 1, y: 0 }}
      transition={{ duration: 0.16 }}
      className="mb-2 flex flex-wrap items-center gap-2 rounded-md bg-accent-soft px-3 py-2"
    >
      <span className="mr-2 text-sm font-medium">
        {n} selected
      </span>
      {actions.map((a) => (
        <Button
          key={a.action}
          size="sm"
          variant={a.confirm ? "danger" : "secondary"}
          disabled={busy}
          onClick={() => (a.confirm ? setConfirm(a) : void exec(a.action))}
        >
          {a.label}
        </Button>
      ))}
      <Button size="sm" variant="ghost" onClick={selection.clear}>
        Clear selection
      </Button>
      <ConfirmDialog
        open={!!confirm}
        onOpenChange={(v) => !v && setConfirm(null)}
        title={`${confirm?.label} ${n} job${n === 1 ? "" : "s"}?`}
        body={
          confirm?.action === "delete"
            ? "Deleted jobs and their history are removed for good. Jobs that are still active are skipped."
            : "Running jobs stop at their next checkpoint; waiting jobs are cancelled immediately."
        }
        actionLabel={`${confirm?.label} ${n} job${n === 1 ? "" : "s"}`}
        onConfirm={() => confirm && void exec(confirm.action)}
        busy={busy}
      />
    </motion.div>
  );
}
