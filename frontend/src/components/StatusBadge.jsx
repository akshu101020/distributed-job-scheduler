export default function StatusBadge({ status }) {
  return (
    <span className={`badge status-${status}`}>
      {status === "running" && <span className="spinner" />}
      {status}
    </span>
  );
}
