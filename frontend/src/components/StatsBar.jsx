const CARDS = [
  { key: "queued", label: "Queued" },
  { key: "scheduled", label: "Scheduled" },
  { key: "running", label: "Running" },
  { key: "retrying", label: "Retrying" },
  { key: "succeeded", label: "Succeeded" },
  { key: "failed", label: "Failed" },
  { key: "cancelled", label: "Cancelled" },
];

export default function StatsBar({ stats, activeFilter, onFilter }) {
  const by = stats?.by_status || {};
  return (
    <section className="stats">
      <button className={`stat stat-total ${activeFilter === "" ? "active" : ""}`} onClick={() => onFilter("")}>
        <span className="stat-value">{stats?.total ?? "–"}</span>
        <span className="stat-label">All jobs</span>
      </button>
      {CARDS.map((c) => (
        <button
          key={c.key}
          className={`stat status-${c.key} ${activeFilter === c.key ? "active" : ""}`}
          onClick={() => onFilter(activeFilter === c.key ? "" : c.key)}
        >
          <span className="stat-value">{by[c.key] ?? "–"}</span>
          <span className="stat-label">{c.label}</span>
        </button>
      ))}
      <div className="stat stat-static">
        <span className="stat-value">
          {stats?.avg_duration_seconds != null ? `${stats.avg_duration_seconds}s` : "–"}
        </span>
        <span className="stat-label">Avg duration</span>
      </div>
    </section>
  );
}
