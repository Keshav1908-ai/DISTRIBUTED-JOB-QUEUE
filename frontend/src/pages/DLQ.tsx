import { useQuery, useQueryClient } from "@tanstack/react-query";
import { CircleCheck } from "lucide-react";
import { useMemo, useState } from "react";
import { Link } from "react-router";
import { toast } from "sonner";
import { BulkBar, useSelection } from "@/components/BulkBar";
import { BarList } from "@/components/charts/charts";
import {
  EmptyState,
  ErrorState,
  FilterBar,
  JobLink,
  Loading,
  PageHeader,
  Pagination,
  Section,
  Table,
  td,
  th,
} from "@/components/common";
import { Button } from "@/components/ui/button";
import { ConfirmDialog } from "@/components/ui/dialog";
import { ChipToggle, Select } from "@/components/ui/form";
import { api, errorMessage } from "@/lib/api";
import { categoryLabel, relative } from "@/lib/format";
import { useParamState, useQueueList } from "@/lib/hooks";

const LIMIT = 50;

const CATEGORY_HELP: Record<string, string> = {
  timeout: "Ran longer than its timeout on the last attempt.",
  worker_lost: "Its worker crashed or stopped responding mid-run.",
  panic: "The handler crashed (a bug in the handler code).",
  no_handler: "No worker knows how to run this job type.",
  unrecoverable: "The handler reported an error that retrying can't fix, so retries were skipped.",
  retries_exhausted: "Failed on every attempt it was given.",
};

export function DLQPage() {
  const qc = useQueryClient();
  const [category, setCategory] = useParamState("category");
  const [queue, setQueue] = useParamState("queue");
  const [offset, setOffset] = useParamState("offset", "0");
  const [confirmAll, setConfirmAll] = useState<"retry" | "delete" | null>(null);
  const [busyAll, setBusyAll] = useState(false);
  const queues = useQueueList();

  const summary = useQuery({ queryKey: ["dlq", "summary"], queryFn: api.dlqSummary, refetchInterval: 5000 });
  const query = { category, queue, limit: LIMIT, offset: Number(offset) || 0 };
  const list = useQuery({ queryKey: ["dlq", query], queryFn: () => api.dlq(query), refetchInterval: 5000 });
  const rows = useMemo(() => list.data?.jobs ?? [], [list.data]);
  const sel = useSelection(rows.map((j) => j.id));
  const total = summary.data?.total ?? 0;

  const runAll = async (action: "retry" | "delete") => {
    setBusyAll(true);
    try {
      const r = await api.dlqBulk(action, [], true);
      toast.success(`${r.succeeded} job${r.succeeded === 1 ? "" : "s"} ${action === "retry" ? "retried" : "deleted"}`);
      void qc.invalidateQueries({ queryKey: ["dlq"] });
      void qc.invalidateQueries({ queryKey: ["jobs"] });
    } catch (e) {
      toast.error(errorMessage(e));
    } finally {
      setBusyAll(false);
      setConfirmAll(null);
    }
  };

  return (
    <>
      <PageHeader
        title="Dead letters"
        intro="Jobs that ran out of attempts or failed in a way retrying can't fix. Nothing here runs again until you retry or replay it."
        actions={
          total > 0 ? (
            <>
              <Button onClick={() => setConfirmAll("retry")}>Retry all</Button>
              <Button variant="danger" onClick={() => setConfirmAll("delete")}>
                Delete all
              </Button>
            </>
          ) : null
        }
      />

      {summary.error ? (
        <ErrorState error={summary.error} onRetry={() => summary.refetch()} />
      ) : summary.data && total === 0 ? (
        <Section>
          <EmptyState
            icon={CircleCheck}
            title="The dead letter queue is empty"
            body="Every job either succeeded or is still being retried. The Testing page has a preset that sends jobs here on purpose."
            action={
              <Link to="/testing" className="text-accent hover:underline">
                Open the Testing page
              </Link>
            }
          />
        </Section>
      ) : (
        <>
          <div className="mb-5 grid gap-5 lg:grid-cols-2">
            <Section title="Why they failed">
              <BarList
                items={(summary.data?.by_category ?? []).map((c) => ({
                  key: c.key,
                  label: (
                    <span title={CATEGORY_HELP[c.key]} className="cursor-help">
                      {categoryLabel(c.key)}
                    </span>
                  ),
                  value: c.count,
                }))}
              />
            </Section>
            <Section title="By job type">
              <BarList items={(summary.data?.by_type ?? []).slice(0, 6).map((c) => ({ key: c.key, label: c.key, value: c.count }))} />
            </Section>
          </div>

          <FilterBar>
            <ChipToggle pressed={category === ""} onToggle={() => setCategory("")}>
              All reasons
            </ChipToggle>
            {(summary.data?.by_category ?? []).map((c) => (
              <ChipToggle key={c.key} pressed={category === c.key} onToggle={() => setCategory(category === c.key ? "" : c.key)}>
                {categoryLabel(c.key)} <span className="text-ink-3 tnum">{c.count}</span>
              </ChipToggle>
            ))}
            <Select aria-label="Queue" value={queue} onChange={(e) => setQueue(e.target.value)} className="ml-auto w-40">
              <option value="">All queues</option>
              {(queues.data ?? []).map((q) => (
                <option key={q.id} value={q.name}>
                  {q.name}
                </option>
              ))}
            </Select>
          </FilterBar>
          {category && CATEGORY_HELP[category] ? <p className="-mt-2 mb-3 text-sm text-ink-2">{CATEGORY_HELP[category]}</p> : null}

          <Section bodyClassName="pt-2">
            <BulkBar
              selection={sel}
              actions={[
                { action: "retry", label: "Retry" },
                { action: "replay", label: "Replay" },
                { action: "delete", label: "Delete", confirm: true },
              ]}
              run={(action, ids) => api.dlqBulk(action, ids)}
              invalidate={["dlq", "jobs"]}
            />
            {list.error ? (
              <ErrorState error={list.error} onRetry={() => list.refetch()} />
            ) : list.isLoading ? (
              <Loading />
            ) : rows.length === 0 ? (
              <EmptyState title="Nothing matches these filters" />
            ) : (
              <>
                <Table>
                  <thead>
                    <tr className="border-b border-rule">
                      <th className={`${th} w-8`}>
                        <input type="checkbox" aria-label="Select all on this page" checked={sel.all} onChange={sel.toggleAll} />
                      </th>
                      <th className={th}>Job</th>
                      <th className={th}>Reason</th>
                      <th className={th}>Last error</th>
                      <th className={`${th} text-right`}>Attempts</th>
                      <th className={th}>Failed</th>
                    </tr>
                  </thead>
                  <tbody>
                    {rows.map((j) => (
                      <tr key={j.id} className="border-b border-rule last:border-0 hover:bg-sunken">
                        <td className={td}>
                          <input type="checkbox" aria-label={`Select ${j.name}`} checked={sel.has(j.id)} onChange={() => sel.toggle(j.id)} />
                        </td>
                        <td className={`${td} max-w-[18rem]`}>
                          <Link to={`/jobs/${j.id}`} className="block truncate font-medium hover:text-accent">
                            {j.name}
                          </Link>
                          <span className="flex gap-2 text-sm text-ink-3">
                            <JobLink id={j.id} className="text-ink-3" />
                            <span className="truncate">
                              {j.type} in {j.queue}
                            </span>
                          </span>
                        </td>
                        <td className={`${td} whitespace-nowrap text-sm`}>{categoryLabel(j.failure_category)}</td>
                        <td className={`${td} max-w-[26rem] truncate text-sm text-ink-2`} title={j.last_error}>
                          {j.last_error || "–"}
                        </td>
                        <td className={`${td} text-right tnum`}>
                          {j.attempts}/{j.max_attempts}
                        </td>
                        <td className={`${td} whitespace-nowrap text-ink-2`}>{relative(j.completed_at ?? j.updated_at)}</td>
                      </tr>
                    ))}
                  </tbody>
                </Table>
                <Pagination total={list.data?.total ?? 0} limit={LIMIT} offset={Number(offset) || 0} onOffset={(o) => setOffset(String(o))} />
                {category ? (
                  <p className="mt-2 text-sm text-ink-3">The reason filter applies to the page shown; paging moves through all dead letters.</p>
                ) : null}
              </>
            )}
          </Section>
        </>
      )}

      <ConfirmDialog
        open={!!confirmAll}
        onOpenChange={(v) => !v && setConfirmAll(null)}
        title={confirmAll === "retry" ? `Retry all ${total} dead letters?` : `Delete all ${total} dead letters?`}
        body={
          confirmAll === "retry"
            ? "Each job goes back to the queue with a fresh set of attempts. Its history is kept. Up to 1,000 jobs per run."
            : "The jobs and their history are removed for good. Up to 1,000 jobs per run."
        }
        actionLabel={confirmAll === "retry" ? "Retry all" : "Delete all"}
        danger={confirmAll === "delete"}
        onConfirm={() => confirmAll && void runAll(confirmAll)}
        busy={busyAll}
      />
    </>
  );
}
