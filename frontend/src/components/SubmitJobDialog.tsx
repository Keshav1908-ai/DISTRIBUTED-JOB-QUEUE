import { useState } from "react";
import { useNavigate } from "react-router";
import { api, ApiError, type SubmitJob } from "@/lib/api";
import { useAction, useQueueList, useSystemStatus } from "@/lib/hooks";
import { PRIORITIES } from "@/lib/types";
import { Button } from "./ui/button";
import { Dialog } from "./ui/dialog";
import { Field, Input, Select, Textarea } from "./ui/form";

const EXAMPLE_PAYLOADS: Record<string, string> = {
  "email.send": '{\n  "to": "ada@example.com",\n  "template": "welcome",\n  "duration_ms": 300\n}',
  "report.generate": '{\n  "report_id": "RPT-2041",\n  "format": "pdf"\n}',
  "demo.flaky": '{\n  "fail_rate": 0.5\n}',
  "demo.long_running": '{\n  "duration_ms": 20000\n}',
};

export function SubmitJobDialog({ open, onOpenChange }: { open: boolean; onOpenChange: (v: boolean) => void }) {
  const navigate = useNavigate();
  const status = useSystemStatus();
  const queues = useQueueList();
  const types = status.data?.handler_types ?? [];
  const [name, setName] = useState("");
  const [type, setType] = useState("email.send");
  const [queue, setQueue] = useState("default");
  const [priority, setPriority] = useState("normal");
  const [payload, setPayload] = useState(EXAMPLE_PAYLOADS["email.send"]);
  const [retries, setRetries] = useState("3");
  const [timeout, setTimeoutS] = useState("60");
  const [delay, setDelay] = useState("");
  const [key, setKey] = useState("");
  const [errors, setErrors] = useState<Record<string, string>>({});

  const submit = useAction((body: SubmitJob) => api.submitJob(body), {
    success: (j) => `Job ${j.name} submitted`,
    invalidate: ["jobs"],
    onSuccess: (j) => {
      onOpenChange(false);
      navigate(`/jobs/${j.id}`);
    },
  });

  const onSubmit = () => {
    const errs: Record<string, string> = {};
    let parsed: unknown = undefined;
    if (!name.trim()) errs.name = "Give the job a name so you can find it later.";
    if (payload.trim()) {
      try {
        parsed = JSON.parse(payload);
        if (typeof parsed !== "object" || parsed === null || Array.isArray(parsed)) errs.payload = "The payload must be a JSON object.";
      } catch (e) {
        errs.payload = `Not valid JSON: ${(e as Error).message}`;
      }
    }
    setErrors(errs);
    if (Object.keys(errs).length) return;
    const body: SubmitJob = {
      name: name.trim(),
      type,
      queue,
      priority,
      payload: parsed,
      max_retries: retries === "" ? undefined : Number(retries),
      timeout: timeout === "" ? undefined : Number(timeout),
      delay_seconds: delay === "" ? undefined : Number(delay),
      idempotency_key: key.trim() || undefined,
    };
    submit.mutate(body, {
      onError: (e) => {
        if (e instanceof ApiError && e.field) setErrors({ [e.field]: e.message.replace(`${e.field}: `, "") });
      },
    });
  };

  return (
    <Dialog
      open={open}
      onOpenChange={onOpenChange}
      wide
      title="Submit a job"
      description="The job is stored first, then dispatched by priority. Workers pick it up within milliseconds."
      footer={
        <>
          <Button variant="ghost" onClick={() => onOpenChange(false)}>
            Cancel
          </Button>
          <Button variant="primary" onClick={onSubmit} disabled={submit.isPending}>
            Submit job
          </Button>
        </>
      }
    >
      <div className="grid gap-4 sm:grid-cols-2">
        <Field label="Name" error={errors.name}>
          {(id) => <Input id={id} value={name} onChange={(e) => setName(e.target.value)} placeholder="send-welcome-email" autoFocus />}
        </Field>
        <Field label="Type" hint="Which handler runs it" error={errors.type}>
          {(id) => (
            <Select
              id={id}
              value={type}
              onChange={(e) => {
                setType(e.target.value);
                if (EXAMPLE_PAYLOADS[e.target.value]) setPayload(EXAMPLE_PAYLOADS[e.target.value]);
              }}
            >
              {(types.length ? types : [type]).map((t) => (
                <option key={t} value={t}>
                  {t}
                </option>
              ))}
            </Select>
          )}
        </Field>
        <Field label="Queue" error={errors.queue}>
          {(id) => (
            <Select id={id} value={queue} onChange={(e) => setQueue(e.target.value)}>
              {(queues.data ?? [{ name: "default", id: "q_default" }]).map((q) => (
                <option key={q.id} value={q.name}>
                  {q.name}
                </option>
              ))}
            </Select>
          )}
        </Field>
        <Field label="Priority" error={errors.priority}>
          {(id) => (
            <Select id={id} value={priority} onChange={(e) => setPriority(e.target.value)}>
              {PRIORITIES.map((p) => (
                <option key={p} value={p}>
                  {p}
                </option>
              ))}
            </Select>
          )}
        </Field>
        <Field label="Payload" hint="JSON object passed to the handler" error={errors.payload} className="sm:col-span-2">
          {(id) => <Textarea id={id} rows={6} value={payload} onChange={(e) => setPayload(e.target.value)} spellCheck={false} />}
        </Field>
        <Field label="Retries" hint="0–25 after the first attempt" error={errors.max_retries}>
          {(id) => <Input id={id} type="number" min={0} max={25} value={retries} onChange={(e) => setRetries(e.target.value)} />}
        </Field>
        <Field label="Timeout (seconds)" error={errors.timeout}>
          {(id) => <Input id={id} type="number" min={1} max={3600} value={timeout} onChange={(e) => setTimeoutS(e.target.value)} />}
        </Field>
        <Field label="Run after (seconds)" hint="Leave empty to run now" error={errors.delay_seconds}>
          {(id) => <Input id={id} type="number" min={0} value={delay} onChange={(e) => setDelay(e.target.value)} placeholder="0" />}
        </Field>
        <Field label="Idempotency key" hint="Same key, same job: resubmitting won't create a duplicate" error={errors.idempotency_key}>
          {(id) => <Input id={id} value={key} onChange={(e) => setKey(e.target.value)} placeholder="optional" />}
        </Field>
      </div>
    </Dialog>
  );
}
