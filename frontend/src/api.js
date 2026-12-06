const BASE = import.meta.env.VITE_API_URL || "";

async function request(path, options = {}) {
  const res = await fetch(`${BASE}${path}`, {
    headers: { "Content-Type": "application/json" },
    ...options,
  });
  const body = await res.json().catch(() => ({}));
  if (!res.ok) {
    const detail = Array.isArray(body.detail)
      ? body.detail.map((d) => `${d.loc?.slice(-1)[0]}: ${d.msg}`).join(", ")
      : body.detail;
    throw new Error(detail || `Request failed (${res.status})`);
  }
  return body;
}

export const api = {
  stats: () => request("/api/stats"),
  workers: () => request("/api/workers"),
  taskTypes: () => request("/api/task-types"),
  jobs: ({ status, limit = 25, offset = 0 } = {}) => {
    const q = new URLSearchParams({ limit, offset });
    if (status) q.set("status", status);
    return request(`/api/jobs?${q}`);
  },
  job: (id) => request(`/api/jobs/${id}`),
  createJob: (data) => request("/api/jobs", { method: "POST", body: JSON.stringify(data) }),
  createBatch: (items) => request("/api/jobs/batch", { method: "POST", body: JSON.stringify(items) }),
  cancel: (id) => request(`/api/jobs/${id}/cancel`, { method: "POST" }),
  retry: (id) => request(`/api/jobs/${id}/retry`, { method: "POST" }),
};
