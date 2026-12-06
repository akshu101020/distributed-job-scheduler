import { timeAgo } from "./JobTable.jsx";

export default function WorkersPanel({ workers, queue }) {
  return (
    <div className="card">
      <h2>Workers <span className="muted">({workers?.length ?? 0})</span></h2>
      {queue && (
        <div className="queue-depths">
          <div><strong>{queue.ready}</strong><span>ready</span></div>
          <div><strong>{queue.delayed}</strong><span>delayed</span></div>
          <div><strong>{queue.processing}</strong><span>in flight</span></div>
        </div>
      )}
      {(!workers || workers.length === 0) && (
        <p className="muted small">No workers online. Start one with <code>python -m app.worker</code>.</p>
      )}
      <ul className="workers">
        {workers?.map((w) => {
          const load = w.concurrency ? w.active_jobs / w.concurrency : 0;
          return (
            <li key={w.id}>
              <div className="worker-top">
                <span className="dot" />
                <span className="mono small">{w.id}</span>
              </div>
              <div className="load"><div style={{ width: `${load * 100}%` }} /></div>
              <div className="muted small">
                {w.active_jobs}/{w.concurrency} busy · {w.processed} ok · {w.failed} failed · beat {timeAgo(w.last_heartbeat)}
              </div>
            </li>
          );
        })}
      </ul>
    </div>
  );
}
