import { useState } from "react";
import { api } from "../api.js";
import StatusBadge from "./StatusBadge.jsx";

const FILTERS = ["", "queued", "scheduled", "running", "retrying", "succeeded", "failed", "cancelled"];

export function timeAgo(iso) {
  if (!iso) return "–";
  const secs = Math.round((Date.now() - new Date(iso.endsWith("Z") || iso.includes("+") ? iso : iso + "Z")) / 1000);
  if (secs < 0) return `in ${Math.abs(secs)}s`;
  if (secs < 60) return `${secs}s ago`;
  if (secs < 3600) return `${Math.floor(secs / 60)}m ago`;
  if (secs < 86400) return `${Math.floor(secs / 3600)}h ago`;
  return new Date(iso).toLocaleString();
}

export default function JobTable({ page, error, statusFilter, onFilter, pageIndex, pageSize, onPage, onSelect, onChanged }) {
  const [busy, setBusy] = useState(null);
  const items = page?.items || [];
  const total = page?.total || 0;
  const lastPage = Math.max(0, Math.ceil(total / pageSize) - 1);

  const act = async (e, fn, id) => {
    e.stopPropagation();
    setBusy(id);
    try {
      await fn(id);
      onChanged();
    } catch (err) {
      alert(err.message);
    } finally {
      setBusy(null);
    }
  };

  return (
    <div className="card">
      <div className="card-head">
        <h2>Jobs</h2>
        <div className="tabs">
          {FILTERS.map((f) => (
            <button key={f || "all"} className={`tab ${statusFilter === f ? "active" : ""}`} onClick={() => onFilter(f)}>
              {f || "all"}
            </button>
          ))}
        </div>
      </div>

      {error && <div className="error">{error}</div>}

      <div className="table-wrap">
        <table>
          <thead>
            <tr>
              <th>Job</th>
              <th>Status</th>
              <th>Priority</th>
              <th>Attempts</th>
              <th>Worker</th>
              <th>Created</th>
              <th>Duration</th>
              <th></th>
            </tr>
          </thead>
          <tbody>
            {items.length === 0 && (
              <tr>
                <td colSpan={8} className="empty">No jobs yet. Create one from the panel on the right.</td>
              </tr>
            )}
            {items.map((j) => (
              <tr key={j.id} onClick={() => onSelect(j.id)} className="clickable">
                <td>
                  <div className="job-name">{j.name || j.task_type}</div>
                  <div className="mono muted small">{j.id.slice(0, 8)} · {j.task_type}</div>
                </td>
                <td><StatusBadge status={j.status} /></td>
                <td>P{j.priority}</td>
                <td>{j.attempts}/{j.max_retries + 1}</td>
                <td className="mono small">{j.worker_id ? j.worker_id.split("-").slice(0, 2).join("-") : "–"}</td>
                <td className="small">{timeAgo(j.created_at)}</td>
                <td className="small">{j.duration_seconds != null ? `${j.duration_seconds}s` : "–"}</td>
                <td className="actions">
                  {["queued", "scheduled", "running", "retrying"].includes(j.status) && (
                    <button className="btn-small" disabled={busy === j.id} onClick={(e) => act(e, api.cancel, j.id)}>Cancel</button>
                  )}
                  {["failed", "cancelled"].includes(j.status) && (
                    <button className="btn-small" disabled={busy === j.id} onClick={(e) => act(e, api.retry, j.id)}>Retry</button>
                  )}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>

      <div className="pager">
        <span className="muted small">{total} job{total === 1 ? "" : "s"}</span>
        <div>
          <button className="btn-small" disabled={pageIndex === 0} onClick={() => onPage(pageIndex - 1)}>‹ Prev</button>
          <span className="small"> Page {pageIndex + 1} of {lastPage + 1} </span>
          <button className="btn-small" disabled={pageIndex >= lastPage} onClick={() => onPage(pageIndex + 1)}>Next ›</button>
        </div>
      </div>
    </div>
  );
}
