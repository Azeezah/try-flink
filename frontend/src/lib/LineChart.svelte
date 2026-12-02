<script>
  let { series = [], label = 'Line chart', height = 250, yMax = null, yFormat = null, markers = [], showTimeAxis = true } = $props();
  let hover = $state(null);
  let allPoints = $derived(series.flatMap(item => item.points.filter(point => Number.isFinite(point.x) && Number.isFinite(point.y))));
  let xMin = $derived(allPoints.length ? Math.min(...allPoints.map(point => point.x)) : 0);
  let xMax = $derived(allPoints.length ? Math.max(...allPoints.map(point => point.x)) : 1);
  let values = $derived(allPoints.map(point => point.y));
  let max = $derived(Number.isFinite(yMax) && yMax > 0 ? yMax : Math.max(1, ...values));
  let plotHeight = $derived(height - 38);
  function formatY(value) { return yFormat ? yFormat(value) : value.toLocaleString(undefined, { maximumFractionDigits: 1 }); }
  function xRatio(x) { return (x - xMin) / (xMax - xMin || 1); }
  function coords(point) { return `${52 + xRatio(point.x) * 542},${12 + plotHeight * (1 - point.y / max)}`; }
  function segments(points) {
    const result = [];
    let segment = [];
    for (const point of points) {
      if (Number.isFinite(point.x) && Number.isFinite(point.y)) segment.push(point);
      else if (segment.length) { result.push(segment); segment = []; }
    }
    if (segment.length) result.push(segment);
    return result;
  }
  function move(event) {
    if (!allPoints.length) return;
    const rect = event.currentTarget.getBoundingClientRect();
    const chartX = (event.clientX - rect.left) / rect.width * 600;
    const ratio = Math.max(0, Math.min(1, (chartX - 52) / 542));
    const time = xMin + ratio * (xMax - xMin);
    const lines = series.map(item => {
      const points = item.points.filter(point => Number.isFinite(point.x) && Number.isFinite(point.y));
      const point = points.reduce((closest, candidate) => !closest || Math.abs(candidate.x - time) < Math.abs(closest.x - time) ? candidate : closest, null);
      return point ? { label: item.label, color: item.color, value: point.y, x: point.x } : null;
    }).filter(Boolean);
    hover = { ratio, time, lines };
  }
  function leave() { hover = null; }
</script>

<div class="line-chart" style={`height:${height}px`} role="group" aria-label={label} onpointermove={move} onpointerleave={leave}>
  <svg viewBox={`0 0 600 ${height}`} preserveAspectRatio="none" aria-hidden="true">
    <g class="grid-lines">
      {#each [0, .333, .667, 1] as step}
        <line x1="52" x2="594" y1={12 + step * plotHeight} y2={12 + step * plotHeight} />
        <text x="44" y={16 + step * plotHeight} text-anchor="end">{formatY(max * (1 - step))}</text>
      {/each}
    </g>
    {#each series as item}
      {#each segments(item.points) as segment}<polyline fill="none" stroke={item.color} stroke-width="2" points={segment.map(coords).join(' ')} />{/each}
    {/each}
    {#each markers.filter(marker => marker.x >= xMin && marker.x <= xMax) as marker}
      <line class="event-marker" x1={52 + xRatio(marker.x) * 542} x2={52 + xRatio(marker.x) * 542} y1="12" y2={height - 26} />
    {/each}
    {#if showTimeAxis}
      <text class="time-axis-label" x="52" y={height - 4}>Start</text>
      <text class="time-axis-label" x="594" y={height - 4} text-anchor="end">Now</text>
    {/if}
    {#if hover}
      <line class="crosshair" x1={52 + hover.ratio * 542} x2={52 + hover.ratio * 542} y1="12" y2={height - 26} />
      {#each hover.lines as item}<circle cx={52 + xRatio(item.x) * 542} cy={12 + plotHeight * (1 - item.value / max)} r="4" fill={item.color} />{/each}
    {/if}
  </svg>
  {#if hover}
    <div class="chart-tooltip" style={`left:${Math.min(90, Math.max(10, hover.ratio * 100))}%`}>
      <strong>{new Date(hover.time * 1000).toLocaleTimeString()}</strong>
      {#each hover.lines as item}<span style={`color:${item.color}`}>{item.label} · {formatY(item.value)}</span>{/each}
    </div>
  {/if}
</div>
