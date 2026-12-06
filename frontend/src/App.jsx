import { useState } from "react";
import { api } from "./api.js";
import { usePolling } from "./usePolling.js";
import StatsBar from "./components/StatsBar.jsx";
import WorkersPanel from "./components/WorkersPanel.jsx";
import CreateJobForm from "./components/CreateJobForm.jsx";
import JobTable from "./components/JobTable.jsx";
import JobDetail from "./components/JobDetail.jsx";

const POLL_MS = 2000;

export default function App() {
  const [statusFilter, setStatusFilter] = useState("");
  const [page, setPage] = useState(0);
  const [selected, setSelected] = useState(null);
  const pageSize = 25;

  const stats = usePolling(api.stats, POLL_MS);
  const workers = usePolling(api.workers, POLL_MS);
  const jobs = usePolling(
    () => api.jobs({ status: statusFilter || undefined, limit: pageSize, offset: page * pageSize }),
    POLL_MS,
    [statusFilter, page]
  );

  const refreshAll = () => {
    stats.refresh();
    jobs.refresh();
  };

  const offline = stats.error && !stats.data;

  return (
    <div className="app">
      <header className="topbar">
        <div>
          <h1>Job Scheduler</h1>
          <p className="muted">Distributed task processing · FastAPI · Redis · PostgreSQL</p>
        </div>
        <span className={`pill ${offline ? "pill-bad" : "pill-good"}`}>
          {offline ? "API unreachable" : "Live · refreshes every 2s"}
        </span>
      </header>

      <StatsBar stats={stats.data} activeFilter={statusFilter} onFilter={(s) => { setStatusFilter(s); setPage(0); }} />

      <div className="layout">
        <main>
          <JobTable
            page={jobs.data}
            error={jobs.error}
            statusFilter={statusFilter}
            onFilter={(s) => { setStatusFilter(s); setPage(0); }}
            pageIndex={page}
            pageSize={pageSize}
            onPage={setPage}
            onSelect={setSelected}
            onChanged={refreshAll}
          />
        </main>
        <aside>
          <CreateJobForm onCreated={refreshAll} />
          <WorkersPanel workers={workers.data} queue={stats.data?.queue} />
        </aside>
      </div>

      {selected && <JobDetail jobId={selected} onClose={() => setSelected(null)} onChanged={refreshAll} />}
    </div>
  );
}
