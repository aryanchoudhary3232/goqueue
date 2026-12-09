// Thin client for the goqueued admin API.
// When the dashboard is served by goqueued itself, the API is same-origin and
// NEXT_PUBLIC_API_URL can stay empty. For `npm run dev`, set it to
// http://localhost:8080 and start goqueued with CORS_ORIGIN=http://localhost:3000.
const BASE = process.env.NEXT_PUBLIC_API_URL ?? "";

export type Status = "pending" | "running" | "completed" | "dead";

export interface Job {
  id: number;
  queue: string;
  kind: string;
  payload: unknown;
  status: Status;
  priority: number;
  attempts: number;
  max_attempts: number;
  run_at: string;
  locked_by?: string;
  last_error?: string;
  created_at: string;
  updated_at: string;
  completed_at?: string;
}

export interface QueueStats {
  queue: string;
  pending: number;
  scheduled: number;
  running: number;
  completed: number;
  dead: number;
  completed_last_minute: number;
}

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(BASE + path, {
    ...init,
    headers: { "Content-Type": "application/json", ...init?.headers },
  });
  if (res.status === 204) return undefined as T;
  const body = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(body.error ?? `HTTP ${res.status}`);
  return body as T;
}

export const api = {
  stats: () => request<{ queues: QueueStats[] }>("/api/stats").then((r) => r.queues),
  jobs: (f: { status?: Status | ""; queue?: string; limit?: number }) => {
    const q = new URLSearchParams();
    if (f.status) q.set("status", f.status);
    if (f.queue) q.set("queue", f.queue);
    q.set("limit", String(f.limit ?? 50));
    return request<{ jobs: Job[] }>(`/api/jobs?${q}`).then((r) => r.jobs);
  },
  retry: (id: number) => request<{ job: Job }>(`/api/jobs/${id}/retry`, { method: "POST" }),
  remove: (id: number) => request<void>(`/api/jobs/${id}`, { method: "DELETE" }),
  enqueue: (body: {
    kind: string;
    queue?: string;
    payload?: unknown;
    priority?: number;
    delay_seconds?: number;
    max_attempts?: number;
  }) => request<{ job: Job; duplicate: boolean }>("/api/jobs", { method: "POST", body: JSON.stringify(body) }),
};
