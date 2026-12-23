import { useInfiniteQuery } from "@tanstack/react-query";
import { Search } from "lucide-react";
import { useEffect, useMemo, useState } from "react";
import { EmptyState, ErrorState, FilterBar, Loading, PageHeader, Section } from "@/components/common";
import { EventRow, severityLabel } from "@/components/EventRow";
import { Button } from "@/components/ui/button";
import { ChipToggle, Input, Select, Switch } from "@/components/ui/form";
import { api } from "@/lib/api";
import { useParamState } from "@/lib/hooks";
import { mergeEvents, useLive } from "@/lib/live";
import type { QFEvent, Severity } from "@/lib/types";

const SEVERITIES: Severity[] = ["error", "warn", "info", "debug"];
const COMPONENTS = ["api", "worker", "monitor", "recovery", "scheduler", "queue", "chaos", "demo"];

function matches(e: QFEvent, sev: string[], component: string, type: string, q: string) {
  if (sev.length && !sev.includes(e.severity)) return false;
  if (component && e.component !== component) return false;
  if (type && !e.type.startsWith(type)) return false;
  if (q && !e.message.toLowerCase().includes(q.toLowerCase())) return false;
  return true;
}

export function EventsPage() {
  const [severity, setSeverity] = useParamState("severity");
  const [component, setComponent] = useParamState("component");
  const [type, setType] = useParamState("type");
  const [q, setQ] = useParamState("q");
  const [search, setSearch] = useState(q);
  const [follow, setFollow] = useState(true);
  const live = useLive();
  const sev = severity ? severity.split(",") : [];

  useEffect(() => {
    const t = window.setTimeout(() => search !== q && setQ(search), 300);
    return () => window.clearTimeout(t);
  }, [search, q, setQ]);

  const filter = { severity: sev, component, type, q, limit: 100 };
  const pages = useInfiniteQuery({
    queryKey: ["events-log", filter],
    queryFn: ({ pageParam }) => api.events({ ...filter, before_id: pageParam || undefined }),
    initialPageParam: 0,
    getNextPageParam: (last) => last.next_before_id,
  });

  // History pages, plus live events that arrived since (when following).
  const history = useMemo(() => (pages.data?.pages ?? []).flatMap((p) => p.events), [pages.data]);
  const newestLoaded = history[0]?.id ?? 0;
  const fresh = follow ? live.events.filter((e) => e.id > newestLoaded && matches(e, sev, component, type, q)) : [];
  const rows = mergeEvents(history, fresh, 5000);

  return (
    <>
      <PageHeader
        title="Events"
        intro="Everything the system records: submissions, claims, retries, crashes, recoveries, schedule runs. New events stream in as they happen."
        actions={
          <label className="flex items-center gap-2 text-sm text-ink-2">
            <Switch checked={follow} onCheckedChange={setFollow} label="Show new events as they arrive" />
            Show new events live
          </label>
        }
      />
      <FilterBar>
        <div className="relative w-64">
          <Search className="pointer-events-none absolute top-2.5 left-2.5 size-4 text-ink-3" aria-hidden />
          <Input aria-label="Search messages" placeholder="Search messages" value={search} onChange={(e) => setSearch(e.target.value)} className="pl-8" />
        </div>
        <Select aria-label="Component" value={component} onChange={(e) => setComponent(e.target.value)} className="w-40">
          <option value="">All components</option>
          {COMPONENTS.map((c) => (
            <option key={c}>{c}</option>
          ))}
        </Select>
        <Input aria-label="Event type prefix" placeholder="Type, e.g. job.retry" value={type} onChange={(e) => setType(e.target.value)} className="w-48" />
        {SEVERITIES.map((s) => (
          <ChipToggle
            key={s}
            pressed={sev.includes(s)}
            onToggle={() => setSeverity((sev.includes(s) ? sev.filter((x) => x !== s) : [...sev, s]).join(","))}
          >
            {severityLabel(s)}
          </ChipToggle>
        ))}
      </FilterBar>
      <Section bodyClassName="pt-2">
        {pages.error ? (
          <ErrorState error={pages.error} onRetry={() => pages.refetch()} />
        ) : pages.isLoading ? (
          <Loading />
        ) : rows.length === 0 ? (
          <EmptyState title="No events match" body="Loosen the filters, or wait for something to happen." />
        ) : (
          <>
            <ul className="divide-y divide-rule">
              {rows.map((e) => (
                <EventRow key={e.id} event={e} />
              ))}
            </ul>
            {pages.hasNextPage ? (
              <div className="pt-3">
                <Button onClick={() => pages.fetchNextPage()} disabled={pages.isFetchingNextPage}>
                  {pages.isFetchingNextPage ? "Loading…" : "Load older events"}
                </Button>
              </div>
            ) : null}
          </>
        )}
      </Section>
    </>
  );
}
