"use client";

import { useState, type FormEvent } from "react";

interface Body {
  kind: string;
  queue?: string;
  payload?: unknown;
  priority?: number;
  delay_seconds?: number;
  max_attempts?: number;
}

export function EnqueueForm({ onSubmit }: { onSubmit: (b: Body) => Promise<void> }) {
  const [kind, setKind] = useState("email.send");
  const [queue, setQueue] = useState("emails");
  const [payload, setPayload] = useState('{"to":"user@example.com"}');
  const [priority, setPriority] = useState(0);
  const [delay, setDelay] = useState(0);
  const [bad, setBad] = useState<string | null>(null);

  async function submit(e: FormEvent) {
    e.preventDefault();
    let parsed: unknown;
    try {
      parsed = payload.trim() ? JSON.parse(payload) : undefined;
    } catch {
      setBad("Payload must be valid JSON");
      return;
    }
    setBad(null);
    await onSubmit({ kind, queue, payload: parsed, priority, delay_seconds: delay });
  }

  return (
    <form className="enqueue" onSubmit={submit}>
      <label>Kind<input value={kind} onChange={(e) => setKind(e.target.value)} required /></label>
      <label>Queue<input value={queue} onChange={(e) => setQueue(e.target.value)} /></label>
      <label style={{ flex: "1 1 220px" }}>Payload (JSON)
        <input className="mono" value={payload} onChange={(e) => setPayload(e.target.value)} />
      </label>
      <label>Priority<input type="number" value={priority} onChange={(e) => setPriority(Number(e.target.value))} style={{ width: 80 }} /></label>
      <label>Delay (s)<input type="number" min={0} value={delay} onChange={(e) => setDelay(Number(e.target.value))} style={{ width: 80 }} /></label>
      <button type="submit">Enqueue</button>
      {bad && <span className="err">{bad}</span>}
    </form>
  );
}
