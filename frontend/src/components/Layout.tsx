import {
  CalendarClock,
  ChartColumn,
  FlaskConical,
  Gauge,
  Layers,
  ListChecks,
  Monitor,
  Moon,
  OctagonX,
  ScrollText,
  Server,
  Sun,
  type LucideIcon,
} from "lucide-react";
import { useEffect, useState } from "react";
import { NavLink, Outlet } from "react-router";
import { int } from "@/lib/format";
import { useLive } from "@/lib/live";
import { useTheme, type ThemePref } from "@/lib/theme";
import { cn } from "@/lib/utils";
import { Segmented } from "./ui/form";

const NAV: { to: string; label: string; icon: LucideIcon }[] = [
  { to: "/", label: "Overview", icon: Gauge },
  { to: "/jobs", label: "Jobs", icon: ListChecks },
  { to: "/queues", label: "Queues", icon: Layers },
  { to: "/workers", label: "Workers", icon: Server },
  { to: "/dlq", label: "Dead letters", icon: OctagonX },
  { to: "/schedules", label: "Schedules", icon: CalendarClock },
  { to: "/analytics", label: "Analytics", icon: ChartColumn },
  { to: "/events", label: "Events", icon: ScrollText },
  { to: "/testing", label: "Testing", icon: FlaskConical },
];

function Wordmark() {
  return (
    <div className="flex items-center gap-2.5 px-2">
      <svg viewBox="0 0 16 16" className="size-6" aria-hidden>
        <rect x="1" y="3" width="4" height="4" rx="1" className="fill-accent" />
        <rect x="6" y="3" width="4" height="4" rx="1" className="fill-accent" />
        <rect x="11" y="3" width="4" height="4" rx="1" className="fill-slot-idle" />
        <rect x="1" y="9" width="4" height="4" rx="1" className="fill-accent" />
        <rect x="6" y="9" width="4" height="4" rx="1" className="fill-slot-idle" />
        <rect x="11" y="9" width="4" height="4" rx="1" className="fill-slot-idle" />
      </svg>
      <span className="font-display text-xl font-semibold tracking-tight">QueueFlow</span>
    </div>
  );
}

function LiveIndicator() {
  const { state, stats } = useLive();
  const processing = stats?.counts.PROCESSING ?? 0;
  return (
    <div className="flex flex-wrap items-center gap-x-5 gap-y-1 text-sm">
      <span className="inline-flex items-center gap-2" role="status">
        <span
          className={cn(
            "size-2 rounded-full",
            state === "live" ? "bg-good" : state === "connecting" ? "bg-rule-strong" : "bg-warning",
          )}
          aria-hidden
        />
        <span className="text-ink-2">
          {state === "live" ? "Live" : state === "connecting" ? "Connecting…" : "Reconnecting…"}
        </span>
      </span>
      {stats ? (
        <>
          <span className="text-ink-2">
            <span className="font-semibold text-ink tnum">{int(stats.pending)}</span> waiting
          </span>
          <span className="text-ink-2">
            <span className="font-semibold text-ink tnum">{int(processing)}</span> running
          </span>
          <span className="text-ink-2">
            <span className="font-semibold text-ink tnum">
              {int(stats.workers.slots_busy)}/{int(stats.workers.slots)}
            </span>{" "}
            slots busy
          </span>
          {stats.chaos.extra_latency_ms > 0 || stats.chaos.failure_rate > 0 ? (
            <NavLink to="/testing" className="text-warning-ink hover:underline">
              Fault injection on
            </NavLink>
          ) : null}
        </>
      ) : null}
    </div>
  );
}

function ServerDownBanner() {
  const { state, stats } = useLive();
  const [show, setShow] = useState(false);
  useEffect(() => {
    if (state === "live") {
      setShow(false);
      return;
    }
    const t = window.setTimeout(() => setShow(true), 4000);
    return () => window.clearTimeout(t);
  }, [state]);
  if (!show) return null;
  return (
    <div role="alert" className="border-b border-warning/60 bg-warning/15 px-6 py-2 text-sm text-ink">
      {stats
        ? "Lost the connection to the server. Reconnecting; numbers on screen may be stale."
        : "Can't reach the QueueFlow server. Start it with "}
      {!stats ? <code className="id">cd backend && go run ./cmd/api</code> : null}
    </div>
  );
}

function ThemeSwitch() {
  const { pref, setPref } = useTheme();
  return (
    <Segmented<ThemePref>
      label="Colour theme"
      value={pref}
      onChange={setPref}
      options={[
        { value: "light", label: <Sun aria-label="Light" /> },
        { value: "system", label: <Monitor aria-label="Match system" /> },
        { value: "dark", label: <Moon aria-label="Dark" /> },
      ]}
    />
  );
}

export function Layout() {
  return (
    <div className="flex min-h-full flex-col lg:flex-row">
      <aside className="flex shrink-0 flex-col gap-4 border-rule bg-panel px-3 py-4 lg:sticky lg:top-0 lg:h-screen lg:w-56 lg:border-r">
        <div className="flex items-center justify-between lg:block">
          <Wordmark />
          <div className="lg:hidden">
            <ThemeSwitch />
          </div>
        </div>
        <nav aria-label="Main" className="relative -mx-1 overflow-x-auto lg:mx-0 lg:overflow-visible">
          <ul className="flex gap-0.5 lg:flex-col">
            {NAV.map(({ to, label, icon: Icon }) => (
              <li key={to}>
                <NavLink
                  to={to}
                  end={to === "/"}
                  className={({ isActive }) =>
                    cn(
                      "flex h-9 items-center gap-2.5 whitespace-nowrap rounded-md px-2.5 text-base transition-colors",
                      isActive ? "bg-accent-soft font-medium text-ink" : "text-ink-2 hover:bg-sunken hover:text-ink",
                    )
                  }
                >
                  {({ isActive }) => (
                    <>
                      <Icon className={cn("size-[18px]", isActive ? "text-accent" : "text-ink-3")} aria-hidden />
                      {label}
                    </>
                  )}
                </NavLink>
              </li>
            ))}
          </ul>
        </nav>
        <div className="mt-auto hidden lg:block">
          <ThemeSwitch />
        </div>
      </aside>
      <div className="flex min-w-0 flex-1 flex-col">
        <ServerDownBanner />
        <div className="border-b border-rule px-6 py-2.5">
          <LiveIndicator />
        </div>
        <main className="mx-auto w-full max-w-[1440px] flex-1 px-4 py-6 sm:px-6">
          <Outlet />
        </main>
      </div>
    </div>
  );
}
