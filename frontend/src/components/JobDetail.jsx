import { api } from "../api.js";
import { usePolling } from "../usePolling.js";
import StatusBadge from "./StatusBadge.jsx";

const fmt = (iso) => (iso ? new Date(iso.endsWith("Z") || iso.includes("+") ? iso : iso + "Z").toLocaleString() : "–");

export default function JobDetail({ jobId, onClose, onChanged }) {
  const { data: job, error, refresh } = usePolling(() => api.job(jobId), 1500, [jobId]);

  const act = async (fn) => {
    try {
      await fn(jobId);
      refresh();
      onChanged();
    } catch (e) {
      alert(e.message);
    }
  };

  return (
    <div className="drawer-backdrop" onClick={onClose}>
      <div className="drawer" onClick={(e) => e.stopPropagation()}>
        <button className="close" onClick={onClose} aria-label="Close">×</button>
        {error && <div className="error">{error}</div>}
        {job && (
          <>
            <h2>{job.name || job.task_type}</h2>
            <p className="mono small muted">{job.id}</p>
            <StatusBadge status={job.status} />

            <dl className="detail">
              <dt>Task type</dt><dd>{job.task_type}</dd>
              <dt>Priority</dt><dd>P{job.priority}</dd>
              <dt>Attempts</dt><dd>{job.attempts} of {job.max_retries + 1}</dd>
              <dt>Timeout</dt><dd>{job.timeout_seconds}s</dd>
              <dt>Worker</dt><dd className="mono small">{job.worker_id || "–"}</dd>
              <dt>Created</dt><dd>{fmt(job.created_at)}</dd>
              <dt>Run at</dt><dd>{fmt(job.run_at)}</dd>
              <dt>Started</dt><dd>{fmt(job.started_at)}</dd>
              <dt>Finished</dt><dd>{fmt(job.finished_at)}</dd>
              <dt>Duration</dt><dd>{job.duration_seconds != null ? `${job.duration_seconds}s` : "–"}</dd>
            </dl>

            <h3>Payload</h3>
            <pre>{JSON.stringify(job.payload, null, 2)}</pre>
            {job.result && (<><h3>Result</h3><pre>{JSON.stringify(job.result, null, 2)}</pre></>)}
            {job.error && (<><h3>Last error</h3><pre className="pre-error">{job.error}</pre></>)}

            <div className="drawer-actions">
              {["queued", "scheduled", "running", "retrying"].includes(job.status) && (
                <button className="btn-small" onClick={() => act(api.cancel)}>Cancel job</button>
              )}
              {["failed", "cancelled"].includes(job.status) && (
                <button className="btn-primary" onClick={() => act(api.retry)}>Retry job</button>
              )}
            </div>
          </>
        )}
      </div>
    </div>
  );
}
