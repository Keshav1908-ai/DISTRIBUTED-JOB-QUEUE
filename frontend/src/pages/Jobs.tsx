import { useQuery } from "@tanstack/react-query";
import { Plus, Search } from "lucide-react";
import { useEffect, useMemo, useState } from "react";
import { Link } from "react-router";
import { BulkBar, useSelection } from "@/components/BulkBar";
import {
  EmptyState,
  ErrorState,
  FilterBar,
  JobLink,
  Loading,
  PageHeader,
  Pagination,
  PriorityMark,
  Section,
  StatusBadge,
  Table,
  jobStatusLabel,
  td,
  th,
} from "@/components/common";
import { SubmitJobDialog } from "@/components/SubmitJobDialog";
import { Button } from "@/components/ui/button";
import { ChipToggle, Input, Select } from "@/components/ui/form";
import { api } from "@/lib/api";
import { duration, relative } from "@/lib/format";
import { useParamState, useQueueList } from "@/lib/hooks";
import { JOB_STATUSES, PRIORITIES, type JobStatus } from "@/lib/types";

const LIMIT = 50;

function toggle(list: string[], v: string) {
  return list.includes(v) ? list.filter((x) => x !== v) : [...list, v];
}

export function JobsPage() {
  const [status, setStatus] = useParamState("status");
  const [priority, setPriority] = useParamState("priority");
  const [queue, setQueue] = useParamState("queue");
  const [type, setType] = useParamState("type");
  const [q, setQ] = useParamState("q");
  const [sort, setSort] = useParamState("sort", "created_at");
  const [offset, setOffset] = useParamState("offset", "0");
  const [search, setSearch] = useState(q);
  const [submitOpen, setSubmitOpen] = useState(false);
  const queues = useQueueList();

  // Debounce free-text search into the URL.
  useEffect(() => {
    const t = window.setTimeout(() => {
      if (search !== q) setQ(search);
    }, 300);
    return () => window.clearTimeout(t);
  }, [search, q, setQ]);

  const statuses = status ? status.split(",") : [];
  const priorities = priority ? priority.split(",") : [];
  const query = {
    status: statuses,
    priority: priorities,
    queue,
    type,
    q,
    sort,
    order: (sort === "priority" || sort === "name" ? "asc" : "desc") as "asc" | "desc",
    limit: LIMIT,
    offset: Number(offset) || 0,
  };
  const jobs = useQuery({ queryKey: ["jobs", query], queryFn: () => api.jobs(query), refetchInterval: 5000 });
  const rows = useMemo(() => jobs.data?.jobs ?? [], [jobs.data]);
  const sel = useSelection(rows.map((j) => j.id));
  const filtered = statuses.length + priorities.length > 0 || !!queue || !!type || !!q;

  return (
    <>
      <PageHeader
        title="Jobs"
        intro="Every job the queue knows about. Filters stay in the address bar, so a filtered view can be bookmarked or shared."
        actions={
          <Button variant="primary" onClick={() => setSubmitOpen(true)}>
            <Plus />
            Submit job
          </Button>
        }
      />
      <FilterBar>
        <div className="relative w-64">
          <Search className="pointer-events-none absolute top-2.5 left-2.5 size-4 text-ink-3" aria-hidden />
          <Input
            aria-label="Search jobs by name or ID"
            placeholder="Name or job ID"
            value={search}
            onChange={(e) => setSearch(e.target.value)}
            className="pl-8"
          />
        </div>
        <Select aria-label="Queue" value={queue} onChange={(e) => setQueue(e.target.value)} className="w-40">
          <option value="">All queues</option>
          {(queues.data ?? []).map((x) => (
            <option key={x.id} value={x.name}>
              {x.name}
            </option>
          ))}
        </Select>
        <Input aria-label="Job type" placeholder="Type, e.g. email.send" value={type} onChange={(e) => setType(e.target.value)} className="w-48" />
        <Select aria-label="Sort by" value={sort} onChange={(e) => setSort(e.target.value)} className="w-44">
          <option value="created_at">Newest first</option>
          <option value="updated_at">Recently changed</option>
          <option value="priority">Priority</option>
          <option value="attempts">Most attempts</option>
          <option value="name">Name</option>
        </Select>
      </FilterBar>
      <FilterBar>
        {JOB_STATUSES.map((s) => (
          <ChipToggle key={s} pressed={statuses.includes(s)} onToggle={() => setStatus(toggle(statuses, s).join(","))}>
            {jobStatusLabel(s as JobStatus)}
          </ChipToggle>
        ))}
        <span className="mx-1 h-5 w-px bg-rule-strong" aria-hidden />
        {PRIORITIES.map((p) => (
          <ChipToggle key={p} pressed={priorities.includes(p)} onToggle={() => setPriority(toggle(priorities, p).join(","))}>
            <span className="capitalize">{p}</span>
          </ChipToggle>
        ))}
      </FilterBar>

      <Section bodyClassName="pt-2">
        <BulkBar
          selection={sel}
          actions={[
            { action: "retry", label: "Retry" },
            { action: "replay", label: "Replay" },
            { action: "cancel", label: "Cancel", confirm: true },
            { action: "delete", label: "Delete", confirm: true },
          ]}
          run={api.bulkJobs}
          invalidate={["jobs", "dlq"]}
        />
        {jobs.error ? (
          <ErrorState error={jobs.error} onRetry={() => jobs.refetch()} />
        ) : jobs.isLoading ? (
          <Loading />
        ) : rows.length === 0 ? (
          filtered ? (
            <EmptyState title="No jobs match these filters" body="Clear a filter or widen the search." />
          ) : (
            <EmptyState
              title="No jobs yet"
              body="Submit one here, or run a demo workload from the Testing page to see the queue in motion."
              action={
                <Link to="/testing" className="text-accent hover:underline">
                  Open the Testing page
                </Link>
              }
            />
          )
        ) : (
          <>
            <Table>
              <thead>
                <tr className="border-b border-rule">
                  <th className={`${th} w-8`}>
                    <input type="checkbox" aria-label="Select all on this page" checked={sel.all} onChange={sel.toggleAll} />
                  </th>
                  <th className={th}>Job</th>
                  <th className={th}>Status</th>
                  <th className={th}>Priority</th>
                  <th className={th}>Queue</th>
                  <th className={`${th} text-right`}>Attempts</th>
                  <th className={`${th} text-right`}>Run time</th>
                  <th className={th}>Created</th>
                </tr>
              </thead>
              <tbody>
                {rows.map((j) => (
                  <tr key={j.id} className="border-b border-rule last:border-0 hover:bg-sunken">
                    <td className={td}>
                      <input type="checkbox" aria-label={`Select ${j.name}`} checked={sel.has(j.id)} onChange={() => sel.toggle(j.id)} />
                    </td>
                    <td className={`${td} max-w-[22rem]`}>
                      <Link to={`/jobs/${j.id}`} className="block truncate font-medium hover:text-accent">
                        {j.name}
                      </Link>
                      <span className="flex gap-2 text-sm text-ink-3">
                        <JobLink id={j.id} className="text-ink-3" />
                        <span className="truncate">{j.type}</span>
                      </span>
                    </td>
                    <td className={td}>
                      <StatusBadge status={j.status} cancelRequested={j.cancel_requested} />
                    </td>
                    <td className={td}>
                      <PriorityMark priority={j.priority} />
                    </td>
                    <td className={`${td} text-ink-2`}>{j.queue}</td>
                    <td className={`${td} text-right tnum`}>
                      {j.attempts}/{j.max_attempts}
                    </td>
                    <td className={`${td} text-right tnum text-ink-2`}>{duration(j.duration_ms)}</td>
                    <td className={`${td} whitespace-nowrap text-ink-2`} title={j.created_at}>
                      {j.status === "SCHEDULED" || j.status === "RETRYING" ? `runs ${relative(j.run_at)}` : relative(j.created_at)}
                    </td>
                  </tr>
                ))}
              </tbody>
            </Table>
            <Pagination
              total={jobs.data?.total ?? 0}
              limit={LIMIT}
              offset={Number(offset) || 0}
              onOffset={(o) => setOffset(String(o))}
            />
          </>
        )}
      </Section>
      <SubmitJobDialog open={submitOpen} onOpenChange={setSubmitOpen} />
    </>
  );
}
