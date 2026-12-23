import { lazy, Suspense, type ComponentType, type LazyExoticComponent } from "react";
import { createBrowserRouter } from "react-router";
import { Loading } from "./components/common";
import { Layout } from "./components/Layout";

// Each page is its own chunk; charts load only with the pages that use them.
function page<K extends string>(load: () => Promise<Record<K, ComponentType>>, name: K) {
  const C: LazyExoticComponent<ComponentType> = lazy(() => load().then((m) => ({ default: m[name] })));
  return (
    <Suspense fallback={<Loading />}>
      <C />
    </Suspense>
  );
}

export const router = createBrowserRouter([
  {
    path: "/",
    element: <Layout />,
    children: [
      { index: true, element: page(() => import("./pages/Overview"), "OverviewPage") },
      { path: "jobs", element: page(() => import("./pages/Jobs"), "JobsPage") },
      { path: "jobs/:id", element: page(() => import("./pages/JobDetail"), "JobDetailPage") },
      { path: "queues", element: page(() => import("./pages/Queues"), "QueuesPage") },
      { path: "workers", element: page(() => import("./pages/Workers"), "WorkersPage") },
      { path: "workers/:id", element: page(() => import("./pages/WorkerDetail"), "WorkerDetailPage") },
      { path: "dlq", element: page(() => import("./pages/DLQ"), "DLQPage") },
      { path: "schedules", element: page(() => import("./pages/Schedules"), "SchedulesPage") },
      { path: "schedules/:id", element: page(() => import("./pages/Schedules"), "ScheduleDetailPage") },
      { path: "analytics", element: page(() => import("./pages/Analytics"), "AnalyticsPage") },
      { path: "events", element: page(() => import("./pages/Events"), "EventsPage") },
      { path: "testing", element: page(() => import("./pages/Testing"), "TestingPage") },
      { path: "*", element: page(() => import("./pages/NotFound"), "NotFoundPage") },
    ],
  },
]);
