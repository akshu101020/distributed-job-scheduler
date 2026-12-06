import { useEffect, useState } from "react";
import { api } from "../api.js";

export default function CreateJobForm({ onCreated }) {
  const [types, setTypes] = useState([]);
  const [taskType, setTaskType] = useState("");
  const [payload, setPayload] = useState("{}");
  const [priority, setPriority] = useState(5);
  const [maxRetries, setMaxRetries] = useState(3);
  const [delay, setDelay] = useState(0);
  const [count, setCount] = useState(1);
  const [message, setMessage] = useState(null);
  const [submitting, setSubmitting] = useState(false);

  useEffect(() => {
    api.taskTypes().then((t) => {
      setTypes(t);
      if (t.length) {
        setTaskType(t[0].name);
        setPayload(JSON.stringify(t[0].example_payload, null, 2));
      }
    }).catch(() => {});
  }, []);

  const selectType = (name) => {
    setTaskType(name);
    const t = types.find((x) => x.name === name);
    if (t) setPayload(JSON.stringify(t.example_payload, null, 2));
  };

  const submit = async (e) => {
    e.preventDefault();
    let parsed;
    try {
      parsed = JSON.parse(payload || "{}");
    } catch {
      setMessage({ kind: "error", text: "Payload must be valid JSON" });
      return;
    }
    const job = {
      task_type: taskType,
      payload: parsed,
      priority: Number(priority),
      max_retries: Number(maxRetries),
      delay_seconds: Number(delay),
    };
    setSubmitting(true);
    try {
      const n = Math.max(1, Math.min(500, Number(count)));
      if (n === 1) await api.createJob(job);
      else await api.createBatch(Array.from({ length: n }, () => job));
      setMessage({ kind: "ok", text: `Submitted ${n} job${n > 1 ? "s" : ""}` });
      onCreated();
    } catch (err) {
      setMessage({ kind: "error", text: err.message });
    } finally {
      setSubmitting(false);
    }
  };

  const description = types.find((t) => t.name === taskType)?.description;

  return (
    <form className="card form" onSubmit={submit}>
      <h2>New job</h2>
      <label>
        Task type
        <select value={taskType} onChange={(e) => selectType(e.target.value)}>
          {types.map((t) => <option key={t.name} value={t.name}>{t.name}</option>)}
        </select>
      </label>
      {description && <p className="muted small">{description}</p>}
      <label>
        Payload (JSON)
        <textarea rows={4} className="mono" value={payload} onChange={(e) => setPayload(e.target.value)} />
      </label>
      <div className="row">
        <label>Priority<input type="number" min={1} max={10} value={priority} onChange={(e) => setPriority(e.target.value)} /></label>
        <label>Retries<input type="number" min={0} max={20} value={maxRetries} onChange={(e) => setMaxRetries(e.target.value)} /></label>
      </div>
      <div className="row">
        <label>Delay (s)<input type="number" min={0} value={delay} onChange={(e) => setDelay(e.target.value)} /></label>
        <label>Copies<input type="number" min={1} max={500} value={count} onChange={(e) => setCount(e.target.value)} /></label>
      </div>
      <button className="btn-primary" disabled={submitting || !taskType}>
        {submitting ? "Submitting…" : "Submit job"}
      </button>
      {message && <div className={message.kind === "ok" ? "success" : "error"}>{message.text}</div>}
    </form>
  );
}
