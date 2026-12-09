// Minimal dependency-free area chart for the last N throughput samples.
export function Sparkline({ values }: { values: number[] }) {
  const w = 600;
  const h = 80;
  if (values.length < 2) {
    return <svg className="spark" viewBox={`0 0 ${w} ${h}`} preserveAspectRatio="none" aria-hidden />;
  }
  const max = Math.max(1, ...values);
  const step = w / (values.length - 1);
  const pts = values.map((v, i) => `${(i * step).toFixed(1)},${(h - (v / max) * (h - 6) - 3).toFixed(1)}`);
  return (
    <svg className="spark" viewBox={`0 0 ${w} ${h}`} preserveAspectRatio="none" role="img"
      aria-label={`Throughput, peak ${max.toFixed(1)} jobs per second`}>
      <polygon points={`0,${h} ${pts.join(" ")} ${w},${h}`} fill="var(--accent)" opacity={0.15} />
      <polyline points={pts.join(" ")} fill="none" stroke="var(--accent)" strokeWidth={2} vectorEffect="non-scaling-stroke" />
    </svg>
  );
}
