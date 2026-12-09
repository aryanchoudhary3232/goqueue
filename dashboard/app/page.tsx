"use client";

import { useCallback, useEffect, useRef, useState } from "react";
import { api, type Job, type QueueStats, type Status } from "@/lib/api";
import { Sparkline } from "@/components/Sparkline";
import { EnqueueForm } from "@/components/EnqueueForm";

const POLL_MS = 2000;
const STATUS_TABS: (Status | "")[] = ["", "pending", "running", "completed", "dead"];

export default function Dashboard() {
  const [stats, setStats] = useState<QueueStats[]>([]);
  const [jobs, setJobs] = useState<Job[]>([]);
  const [status, setStatus] = useState<Status | "">("dead");
  const [queue, setQueue] = useState("");
  const [error, setError] = useState<string | null>(null);
  const [rate, setRate] = useState<number[]>([]);
  const last = useRef<{ completed: number; at: number } | null>(null);

  const refresh = useCallback(async () => {
    try {
      const [s, j] = await Promise.all([api.stats(), api.jobs({ status, queue })]);
      setStats(s);
      setJobs(j);
      setError(null);

      // Throughput = change in total completed jobs between polls.
      const completed = s.reduce((n, q) => n + q.completed, 0);
      const now = Date.now();
      const prev = last.current;
      if (prev && completed >= prev.completed) {
        const perSec = (completed - prev.completed) / ((now - prev.at) / 1000);
        setRate((r) => [...r.slice(-59), perSec]);
      }
      last.current = { completed, at: now };
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  }, [status, queue]);

  useEffect(() => {
    refresh();
    const t = setInterval(refresh, POLL_MS);
    return () => clearInterval(t);
  }, [refresh]);

  const totals = stats.reduce(
    (t, q) => ({
      pending: t.pending + q.pending,
      scheduled: t.scheduled + q.scheduled,
      running: t.running + q.running,
      completed: t.completed + q.completed,
      dead: t.dead + q.dead,
    }),
    { pending: 0, scheduled: 0, running: 0, completed: 0, dead: 0 },
  );

  async function act(fn: () => Promise<unknown>) {
    try {
      await fn();
      await refresh();
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  }

  return (
    <main>
      <header>
        <h1>goqueue</h1>
        <span className="muted">Postgres-backed job queue · refreshes every {POLL_MS / 1000}s</span>
      </header>

      {error && <div className="banner">API error: {error}</div>}

      <section className="grid" style={{ marginTop: 16 }}>
        {(
          [
            ["Ready", totals.pending, "pending"],
            ["Scheduled", totals.scheduled, "pending"],
            ["Running", totals.running, "running"],
            ["Completed", totals.completed, "completed"],
            ["Dead", totals.dead, "dead"],
          ] as const
        ).map(([label, value, tone]) => (
          <div className="panel stat" key={label} style={{ marginTop: 0 }}>
            <div className="label">{label}</div>
            <div className="value" style={{ color: `var(--${tone})` }}>
              {value.toLocaleString()}
            </div>
          </div>
        ))}
      </section>

      <section className="panel">
        <h2>
          Throughput{" "}
          <span className="muted">
            {rate.length ? `${rate[rate.length - 1].toFixed(1)} jobs/s now` : "collecting…"}
          </span>
        </h2>
        <Sparkline values={rate} />
      </section>

      <section className="panel">
        <h2>Queues</h2>
        <div className="table-wrap">
          <table className="queues">
            <thead>
              <tr>
                <th>Queue</th><th>Ready</th><th>Scheduled</th><th>Running</th>
                <th>Completed</th><th>Dead</th><th>Done / last min</th>
              </tr>
            </thead>
            <tbody>
              {stats.length === 0 && (
                <tr><td colSpan={7} className="muted">No jobs yet.</td></tr>
              )}
              {stats.map((q) => (
                <tr key={q.queue}>
                  <td className="mono">{q.queue}</td>
                  <td>{q.pending}</td><td>{q.scheduled}</td><td>{q.running}</td>
                  <td>{q.completed}</td><td style={{ color: q.dead ? "var(--dead)" : undefined }}>{q.dead}</td>
                  <td>{q.completed_last_minute}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </section>

      <section className="panel">
        <h2>Enqueue a job</h2>
        <EnqueueForm onSubmit={(body) => act(() => api.enqueue(body))} />
      </section>

      <section className="panel">
        <h2>Jobs</h2>
        <div className="tabs">
          {STATUS_TABS.map((s) => (
            <button key={s || "all"} className={status === s ? "active" : ""} onClick={() => setStatus(s)}>
              {s || "all"}
            </button>
          ))}
          <select value={queue} onChange={(e) => setQueue(e.target.value)} aria-label="Filter by queue">
            <option value="">all queues</option>
            {stats.map((q) => <option key={q.queue} value={q.queue}>{q.queue}</option>)}
          </select>
        </div>
        <div className="table-wrap">
          <table className="jobs">
            <thead>
              <tr>
                <th>ID</th><th>Kind</th><th>Queue</th><th>Status</th><th>Attempts</th>
                <th>Run at</th><th>Last error</th><th></th>
              </tr>
            </thead>
            <tbody>
              {jobs.length === 0 && (
                <tr><td colSpan={8} className="muted">No {status || ""} jobs.</td></tr>
              )}
              {jobs.map((j) => (
                <tr key={j.id}>
                  <td className="mono">{j.id}</td>
                  <td className="mono">{j.kind}</td>
                  <td className="mono">{j.queue}</td>
                  <td><span className={`badge ${j.status}`}>{j.status}</span></td>
                  <td>{j.attempts}/{j.max_attempts}</td>
                  <td className="mono">{new Date(j.run_at).toLocaleTimeString()}</td>
                  <td className="err mono">{j.last_error?.split("\n")[0] ?? ""}</td>
                  <td style={{ whiteSpace: "nowrap" }}>
                    {j.status === "dead" && (
                      <button onClick={() => act(() => api.retry(j.id))}>Retry</button>
                    )}{" "}
                    {j.status !== "running" && (
                      <button className="danger" onClick={() => act(() => api.remove(j.id))}>Delete</button>
                    )}
                  </td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </section>
    </main>
  );
}
