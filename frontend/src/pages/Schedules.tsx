import { useQuery } from "@tanstack/react-query";
import { ArrowLeft, Pencil, Play, Plus, Trash2 } from "lucide-react";
import { useEffect, useState } from "react";
import { Link, useNavigate, useParams } from "react-router";
import {
  EmptyState,
  ErrorState,
  Facts,
  JsonBlock,
  Loading,
  PageHeader,
  PriorityMark,
  Section,
  StatusBadge,
  Table,
  td,
  th,
} from "@/components/common";
import { Button } from "@/components/ui/button";
import { ConfirmDialog, Dialog } from "@/components/ui/dialog";
import { Field, Input, Select, Switch, Textarea } from "@/components/ui/form";
import { api, ApiError, errorMessage, type ScheduleInput } from "@/lib/api";
import { dateTime, prettyJSON, relative } from "@/lib/format";
import { useAction, useQueueList, useSystemStatus } from "@/lib/hooks";
import { PRIORITIES, type Schedule, type SchedulePreview } from "@/lib/types";

const PRESETS = [
  { label: "Every minute", cron: "* * * * *" },
  { label: "Every 5 minutes", cron: "*/5 * * * *" },
  { label: "Hourly", cron: "@hourly" },
  { label: "Daily at 09:00", cron: "0 9 * * *" },
  { label: "Weekdays at 09:00", cron: "0 9 * * mon-fri" },
  { label: "Mondays at 06:30", cron: "30 6 * * mon" },
];

export function SchedulesPage() {
  const list = useQuery({ queryKey: ["schedules"], queryFn: api.schedules, refetchInterval: 5000 });
  const [editing, setEditing] = useState<Schedule | "new" | null>(null);
  const toggle = useAction((s: { id: string; on: boolean }) => api.setScheduleEnabled(s.id, s.on), {
    success: (s) => `${s.name} ${s.enabled ? "enabled" : "paused"}`,
    invalidate: ["schedules"],
  });
  const trigger = useAction((id: string) => api.triggerSchedule(id), { success: (j) => `Ran now as job ${j.name}`, invalidate: ["schedules", "jobs"] });
  const schedules = list.data?.schedules ?? [];

  return (
    <>
      <PageHeader
        title="Schedules"
        intro="Recurring jobs on a cron timetable. Each run is submitted like any other job. If the server was down, missed runs fire once when it's back, not as a burst."
        actions={
          <Button variant="primary" onClick={() => setEditing("new")}>
            <Plus />
            New schedule
          </Button>
        }
      />
      <Section bodyClassName="pt-2">
        {list.error ? (
          <ErrorState error={list.error} onRetry={() => list.refetch()} />
        ) : list.isLoading ? (
          <Loading />
        ) : schedules.length === 0 ? (
          <EmptyState
            title="No schedules yet"
            body="Create one to run a job every minute, every night, or every Monday morning."
            action={
              <Button variant="primary" onClick={() => setEditing("new")}>
                New schedule
              </Button>
            }
          />
        ) : (
          <Table>
            <thead>
              <tr className="border-b border-rule">
                <th className={th}>Schedule</th>
                <th className={th}>When</th>
                <th className={th}>Next run</th>
                <th className={th}>Last run</th>
                <th className={`${th} text-right`}>Runs</th>
                <th className={th}>Active</th>
                <th className={th}>
                  <span className="sr-only">Actions</span>
                </th>
              </tr>
            </thead>
            <tbody>
              {schedules.map((s) => (
                <tr key={s.id} className="border-b border-rule last:border-0">
                  <td className={td}>
                    <Link to={`/schedules/${s.id}`} className="font-medium hover:text-accent">
                      {s.name}
                    </Link>
                    <span className="block text-sm text-ink-3">
                      {s.job_type} in {s.queue}
                    </span>
                  </td>
                  <td className={td}>
                    <span className="block">{s.description}</span>
                    <span className="id text-ink-3">
                      {s.cron_expression}
                      {s.timezone !== "UTC" ? `, ${s.timezone}` : ""}
                    </span>
                  </td>
                  <td className={`${td} whitespace-nowrap`} title={dateTime(s.next_run_at)}>
                    {s.enabled ? relative(s.next_run_at) : <span className="text-ink-3">paused</span>}
                  </td>
                  <td className={`${td} whitespace-nowrap text-ink-2`} title={dateTime(s.last_run_at)}>
                    {relative(s.last_run_at)}
                    {s.last_error ? <span className="block text-sm text-critical-ink">skipped: {s.last_error}</span> : null}
                  </td>
                  <td className={`${td} text-right tnum`}>{s.fire_count}</td>
                  <td className={td}>
                    <Switch checked={s.enabled} onCheckedChange={(on) => toggle.mutate({ id: s.id, on })} label={`${s.name} active`} />
                  </td>
                  <td className={`${td} text-right whitespace-nowrap`}>
                    <Button size="sm" variant="ghost" onClick={() => trigger.mutate(s.id)}>
                      <Play />
                      Run now
                    </Button>
                    <Button size="icon" variant="ghost" aria-label={`Edit ${s.name}`} onClick={() => setEditing(s)}>
                      <Pencil />
                    </Button>
                  </td>
                </tr>
              ))}
            </tbody>
          </Table>
        )}
      </Section>
      {editing ? <ScheduleDialog schedule={editing === "new" ? null : editing} onClose={() => setEditing(null)} /> : null}
    </>
  );
}

function usePreview(cron: string, tz: string) {
  const [state, setState] = useState<{ data?: SchedulePreview; error?: string }>({});
  useEffect(() => {
    if (!cron.trim()) {
      setState({});
      return;
    }
    let live = true;
    const t = window.setTimeout(() => {
      api
        .previewSchedule(cron, tz || "UTC")
        .then((data) => live && setState({ data }))
        .catch((e) => live && setState({ error: errorMessage(e).replace(/^(cron_expression|timezone): /, "") }));
    }, 250);
    return () => {
      live = false;
      window.clearTimeout(t);
    };
  }, [cron, tz]);
  return state;
}

const BROWSER_TZ = Intl.DateTimeFormat().resolvedOptions().timeZone || "UTC";

function ScheduleDialog({ schedule, onClose }: { schedule: Schedule | null; onClose: () => void }) {
  const status = useSystemStatus();
  const queues = useQueueList();
  const [name, setName] = useState(schedule?.name ?? "");
  const [jobType, setJobType] = useState(schedule?.job_type ?? "report.generate");
  const [queue, setQueue] = useState(schedule?.queue ?? "default");
  const [priority, setPriority] = useState<string>(schedule?.priority ?? "normal");
  const [cron, setCron] = useState(schedule?.cron_expression ?? "0 9 * * mon-fri");
  const [tz, setTz] = useState(schedule?.timezone ?? BROWSER_TZ);
  const [payload, setPayload] = useState(schedule ? prettyJSON(schedule.payload) : '{\n  "format": "pdf"\n}');
  const [retries, setRetries] = useState(String(schedule ? schedule.max_attempts - 1 : 3));
  const [errors, setErrors] = useState<Record<string, string>>({});
  const preview = usePreview(cron, tz);

  const save = useAction(
    (body: ScheduleInput) => (schedule ? api.updateSchedule(schedule.id, body) : api.createSchedule(body)),
    { success: (s) => (schedule ? `${s.name} saved` : `${s.name} created`), invalidate: ["schedules"], onSuccess: onClose },
  );

  const submit = () => {
    let parsed: unknown;
    try {
      parsed = payload.trim() ? JSON.parse(payload) : undefined;
    } catch (e) {
      setErrors({ payload: `Not valid JSON: ${(e as Error).message}` });
      return;
    }
    const body: ScheduleInput = {
      job_type: jobType,
      queue,
      priority,
      cron_expression: cron.trim(),
      timezone: tz,
      payload: parsed,
      max_retries: Number(retries),
    };
    if (!schedule) body.name = name.trim();
    save.mutate(body, {
      onError: (e) => {
        if (e instanceof ApiError && e.field) setErrors({ [e.field]: e.message.replace(`${e.field}: `, "") });
      },
    });
  };

  const types = status.data?.handler_types ?? [jobType];
  return (
    <Dialog
      open
      wide
      onOpenChange={(v) => !v && onClose()}
      title={schedule ? `Edit ${schedule.name}` : "New schedule"}
      footer={
        <>
          <Button variant="ghost" onClick={onClose}>
            Cancel
          </Button>
          <Button variant="primary" onClick={submit} disabled={save.isPending || !!preview.error}>
            {schedule ? "Save schedule" : "Create schedule"}
          </Button>
        </>
      }
    >
      <div className="grid gap-4 sm:grid-cols-2">
        {!schedule ? (
          <Field label="Name" hint="Lowercase, e.g. nightly-report" error={errors.name}>
            {(id) => <Input id={id} value={name} onChange={(e) => setName(e.target.value)} autoFocus />}
          </Field>
        ) : null}
        <Field label="Job type" error={errors.job_type}>
          {(id) => (
            <Select id={id} value={jobType} onChange={(e) => setJobType(e.target.value)}>
              {types.map((t) => (
                <option key={t}>{t}</option>
              ))}
            </Select>
          )}
        </Field>
        <Field label="Queue" error={errors.queue}>
          {(id) => (
            <Select id={id} value={queue} onChange={(e) => setQueue(e.target.value)}>
              {(queues.data ?? []).map((q) => (
                <option key={q.id} value={q.name}>
                  {q.name}
                </option>
              ))}
            </Select>
          )}
        </Field>
        <Field label="Priority">
          {(id) => (
            <Select id={id} value={priority} onChange={(e) => setPriority(e.target.value)}>
              {PRIORITIES.map((p) => (
                <option key={p}>{p}</option>
              ))}
            </Select>
          )}
        </Field>

        <div className="flex flex-col gap-3 rounded-md border border-rule bg-sunken p-3 sm:col-span-2">
          <div className="flex flex-wrap gap-1.5">
            {PRESETS.map((p) => (
              <Button key={p.cron} size="sm" variant={cron === p.cron ? "primary" : "secondary"} onClick={() => setCron(p.cron)}>
                {p.label}
              </Button>
            ))}
          </div>
          <div className="grid gap-3 sm:grid-cols-[1fr_14rem]">
            <Field
              label="Cron expression"
              hint="minute hour day-of-month month day-of-week, or @hourly, @daily, @weekly"
              error={errors.cron_expression ?? preview.error}
            >
              {(id) => <Input id={id} value={cron} onChange={(e) => setCron(e.target.value)} className="font-mono" spellCheck={false} />}
            </Field>
            <Field label="Time zone" error={errors.timezone}>
              {(id) => <Input id={id} value={tz} onChange={(e) => setTz(e.target.value)} placeholder="UTC" />}
            </Field>
          </div>
          {preview.data ? (
            <div>
              <p className="font-medium">{preview.data.description}</p>
              <p className="mt-1 text-sm text-ink-2">
                Next runs:{" "}
                {preview.data.next_runs.slice(0, 3).map((t, i) => (
                  <span key={t}>
                    {i > 0 ? ", " : ""}
                    <time dateTime={t}>{dateTime(t)}</time>
                  </span>
                ))}
              </p>
            </div>
          ) : null}
        </div>

        <Field label="Payload" hint="JSON object sent with every run" error={errors.payload} className="sm:col-span-2">
          {(id) => <Textarea id={id} rows={4} value={payload} onChange={(e) => setPayload(e.target.value)} spellCheck={false} />}
        </Field>
        <Field label="Retries per run" error={errors.max_retries}>
          {(id) => <Input id={id} type="number" min={0} max={25} value={retries} onChange={(e) => setRetries(e.target.value)} />}
        </Field>
      </div>
    </Dialog>
  );
}

export function ScheduleDetailPage() {
  const { id = "" } = useParams();
  const navigate = useNavigate();
  const [editing, setEditing] = useState(false);
  const [deleting, setDeleting] = useState(false);
  const detail = useQuery({ queryKey: ["schedules", id], queryFn: () => api.schedule(id), refetchInterval: 5000 });
  const trigger = useAction(() => api.triggerSchedule(id), { success: (j) => `Ran now as job ${j.name}`, invalidate: ["schedules", "jobs"] });
  const del = useAction(() => api.deleteSchedule(id), {
    success: "Schedule deleted",
    invalidate: ["schedules"],
    onSuccess: () => navigate("/schedules"),
  });
  if (detail.error) return <ErrorState error={detail.error} onRetry={() => detail.refetch()} />;
  if (!detail.data) return <Loading />;
  const { schedule: s, recent_jobs, total_jobs, next_runs } = detail.data;

  return (
    <>
      <Link to="/schedules" className="mb-3 inline-flex items-center gap-1 text-sm text-ink-2 hover:text-accent">
        <ArrowLeft className="size-4" aria-hidden />
        Schedules
      </Link>
      <PageHeader
        title={s.name}
        intro={`${s.description}${s.timezone !== "UTC" ? ` (${s.timezone})` : ""}${s.enabled ? "" : ". Paused."}`}
        actions={
          <>
            <Button onClick={() => trigger.mutate(undefined)}>
              <Play />
              Run now
            </Button>
            <Button onClick={() => setEditing(true)}>
              <Pencil />
              Edit
            </Button>
            <Button variant="danger" onClick={() => setDeleting(true)}>
              <Trash2 />
              Delete
            </Button>
          </>
        }
      />
      <div className="mb-5 grid gap-5 lg:grid-cols-[2fr_1fr]">
        <Section title="Details">
          <Facts
            items={[
              { label: "Cron", value: <span className="id">{s.cron_expression}</span> },
              { label: "Job type", value: s.job_type },
              { label: "Queue", value: s.queue },
              { label: "Priority", value: <PriorityMark priority={s.priority} /> },
              { label: "Attempts per run", value: s.max_attempts },
              { label: "Runs so far", value: s.fire_count },
              { label: "Last run", value: relative(s.last_run_at) },
              { label: "Jobs created", value: total_jobs },
            ]}
          />
          {s.last_error ? <p className="mt-3 text-sm text-critical-ink">The last run was skipped: {s.last_error}</p> : null}
          <h3 className="mt-4 mb-2 text-base">Payload</h3>
          <JsonBlock value={s.payload} empty="No payload" />
        </Section>
        <Section title="Upcoming">
          {s.enabled && next_runs?.length ? (
            <ol className="flex flex-col gap-1.5">
              {next_runs.map((t) => (
                <li key={t} className="flex justify-between gap-3">
                  <time dateTime={t}>{dateTime(t)}</time>
                  <span className="text-ink-3">{relative(t)}</span>
                </li>
              ))}
            </ol>
          ) : (
            <p className="text-ink-3">Paused. Turn it back on from the schedule list.</p>
          )}
        </Section>
      </div>
      <Section title="Recent runs">
        {recent_jobs.length === 0 ? (
          <p className="py-2 text-ink-3">No runs yet.</p>
        ) : (
          <Table>
            <thead>
              <tr className="border-b border-rule">
                <th className={th}>Job</th>
                <th className={th}>Status</th>
                <th className={`${th} text-right`}>Attempts</th>
                <th className={th}>Created</th>
              </tr>
            </thead>
            <tbody>
              {recent_jobs.map((j) => (
                <tr key={j.id} className="border-b border-rule last:border-0">
                  <td className={td}>
                    <Link to={`/jobs/${j.id}`} className="id text-accent hover:underline">
                      {j.id}
                    </Link>
                  </td>
                  <td className={td}>
                    <StatusBadge status={j.status} />
                  </td>
                  <td className={`${td} text-right tnum`}>
                    {j.attempts}/{j.max_attempts}
                  </td>
                  <td className={`${td} text-ink-2`}>{relative(j.created_at)}</td>
                </tr>
              ))}
            </tbody>
          </Table>
        )}
      </Section>
      {editing ? <ScheduleDialog schedule={s} onClose={() => setEditing(false)} /> : null}
      <ConfirmDialog
        open={deleting}
        onOpenChange={setDeleting}
        title={`Delete ${s.name}?`}
        body="No further runs are created. Jobs it already created are kept."
        actionLabel="Delete schedule"
        onConfirm={() => del.mutate(undefined)}
        busy={del.isPending}
      />
    </>
  );
}
