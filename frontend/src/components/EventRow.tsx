import { CircleAlert, CircleX, Info, Bug, type LucideIcon } from "lucide-react";
import { motion } from "motion/react";
import { Link } from "react-router";
import { clock, dateTime } from "@/lib/format";
import type { QFEvent, Severity } from "@/lib/types";
import { cn } from "@/lib/utils";

const SEV: Record<Severity, { label: string; icon: LucideIcon; tone: string }> = {
  debug: { label: "Debug", icon: Bug, tone: "text-ink-3" },
  info: { label: "Info", icon: Info, tone: "text-ink-3" },
  warn: { label: "Warning", icon: CircleAlert, tone: "text-warning-ink" },
  error: { label: "Error", icon: CircleX, tone: "text-critical-ink" },
};

export function SeverityIcon({ severity }: { severity: Severity }) {
  const s = SEV[severity] ?? SEV.info;
  const Icon = s.icon;
  return <Icon className={cn("size-4 shrink-0", s.tone)} aria-label={s.label} />;
}

export function severityLabel(s: Severity) {
  return SEV[s]?.label ?? s;
}

/**
 * One event: time, severity, message, links to the job and worker it names.
 * In live feeds (`arrive`), a new row slides in so the eye catches what
 * changed; reduced-motion users get it instantly (MotionConfig).
 */
export function EventRow({ event: e, dense = false, arrive = false }: { event: QFEvent; dense?: boolean; arrive?: boolean }) {
  return (
    <motion.li
      layout={arrive ? "position" : false}
      initial={arrive ? { opacity: 0, y: -6 } : false}
      animate={{ opacity: 1, y: 0 }}
      transition={{ duration: 0.22, ease: "easeOut" }}
      className={cn("grid grid-cols-[auto_auto_1fr] items-start gap-x-2.5 rounded-md px-1", dense ? "py-1.5" : "py-2")}
    >
      <time dateTime={e.time} title={dateTime(e.time)} className="pt-px text-sm text-ink-3 tnum">
        {clock(e.time)}
      </time>
      <span className="pt-0.5">
        <SeverityIcon severity={e.severity} />
      </span>
      <div className="min-w-0 [overflow-wrap:anywhere]">
        <p className={cn("text-ink", dense ? "line-clamp-2 text-sm" : "text-base")}>{e.message}</p>
        {!dense ? (
          <p className="mt-0.5 flex flex-wrap gap-x-3 text-sm text-ink-3">
            <span>{e.type}</span>
            <span>{e.component}</span>
            {e.job_id ? (
              <Link to={`/jobs/${e.job_id}`} className="id text-accent hover:underline">
                {e.job_id}
              </Link>
            ) : null}
            {e.worker_id ? (
              <Link to={`/workers/${e.worker_id}`} className="id text-accent hover:underline">
                {e.worker_id}
              </Link>
            ) : null}
          </p>
        ) : null}
      </div>
    </motion.li>
  );
}
