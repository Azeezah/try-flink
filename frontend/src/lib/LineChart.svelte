<script>
  let {
    series = [],
    label = 'Line chart',
    height = 230,
    yMax = null,
    yFormat = null,
    markers = [],
    showTimeAxis = true,
    showLegend = true,
  } = $props();

  let canvas = $state(null);
  let chartWidth = $state(0);
  let hover = $state(null);
  const left = 44;
  const right = 12;
  const top = 12;

  let points = $derived(series.flatMap(item => item.points.filter(point =>
    Number.isFinite(point.x) && Number.isFinite(point.y))));
  let xMin = $derived(points.length ? Math.min(...points.map(point => point.x)) : 0);
  let xMax = $derived(points.length ? Math.max(...points.map(point => point.x)) : 1);
  let minimum = $derived(Math.min(0, ...points.map(point => point.y)));
  let maximum = $derived(Number.isFinite(yMax) && yMax > minimum
    ? yMax
    : Math.max(1, ...points.map(point => point.y)));

  function formatY(value) {
    return yFormat
      ? yFormat(value)
      : value.toLocaleString(undefined, { minimumFractionDigits: 1, maximumFractionDigits: 1 });
  }

  function seriesColor(item, index) {
    return item.color || ['#527ba2', '#b26767', '#6d9b78', '#9b83bd'][index % 4];
  }

  function xFor(value, width) {
    const plotWidth = Math.max(1, width - left - right);
    if (xMax <= xMin) return left + plotWidth / 2;
    return left + (value - xMin) / (xMax - xMin || 1) * plotWidth;
  }

  function yFor(value, heightValue) {
    const bottom = showTimeAxis ? 27 : 12;
    const plotHeight = Math.max(1, heightValue - top - bottom);
    const span = Math.max(1, maximum - minimum);
    return top + plotHeight * (1 - (value - minimum) / span);
  }

  $effect(() => {
    if (!canvas) return;
    const observer = new ResizeObserver(entries => {
      chartWidth = entries[0]?.contentRect.width || canvas.clientWidth;
    });
    observer.observe(canvas.parentElement);
    chartWidth = canvas.parentElement?.getBoundingClientRect().width || canvas.clientWidth;
    return () => observer.disconnect();
  });

  $effect(() => {
    const node = canvas;
    const width = chartWidth;
    const activeHover = hover;
    if (!node || width <= 0) return;

    const ratio = window.devicePixelRatio || 1;
    node.width = Math.round(width * ratio);
    node.height = Math.round(height * ratio);
    const context = node.getContext('2d');
    context.setTransform(ratio, 0, 0, ratio, 0, 0);
    context.clearRect(0, 0, width, height);

    const bottom = showTimeAxis ? 27 : 12;
    const plotHeight = Math.max(1, height - top - bottom);
    const plotWidth = Math.max(1, width - left - right);
    const span = Math.max(1, maximum - minimum);

    context.strokeStyle = '#e8edef';
    context.fillStyle = '#77858a';
    context.font = '10px system-ui, sans-serif';
    context.textAlign = 'right';
    context.textBaseline = 'alphabetic';
    for (let index = 0; index <= 3; index += 1) {
      const fraction = index / 3;
      const y = top + plotHeight * fraction;
      const value = maximum - span * fraction;
      context.beginPath();
      context.moveTo(left, y);
      context.lineTo(width - right, y);
      context.stroke();
      context.fillText(formatY(value), left - 6, y + 3);
    }

    series.forEach((item, index) => {
      const valid = item.points.filter(point => Number.isFinite(point.x) && Number.isFinite(point.y));
      if (!valid.length) return;
      context.beginPath();
      context.lineWidth = 2;
      context.strokeStyle = seriesColor(item, index);
      context.fillStyle = context.strokeStyle;

      if (valid.length === 1) {
        const point = valid[0];
        context.fillRect(xFor(point.x, width) - 2, yFor(point.y, height) - 2, 4, 4);
        return;
      }

      let drawing = false;
      for (const point of item.points) {
        if (!Number.isFinite(point.x) || !Number.isFinite(point.y)) {
          drawing = false;
          continue;
        }
        const x = xFor(point.x, width);
        const y = yFor(point.y, height);
        if (drawing) context.lineTo(x, y);
        else context.moveTo(x, y);
        drawing = true;
      }
      context.stroke();
    });

    for (const marker of markers) {
      if (!Number.isFinite(marker.x) || marker.x < xMin || marker.x > xMax) continue;
      const x = xFor(marker.x, width);
      context.save();
      context.strokeStyle = '#77858a';
      context.fillStyle = '#657177';
      context.lineWidth = 1;
      context.setLineDash([4, 4]);
      context.beginPath();
      context.moveTo(x, top);
      context.lineTo(x, height - bottom);
      context.stroke();
      context.setLineDash([]);
      if (marker.label) {
        context.textAlign = x > width / 2 ? 'right' : 'left';
        context.textBaseline = 'top';
        context.fillText(marker.label, x + (x > width / 2 ? -4 : 4), top + 2);
      }
      context.restore();
    }

    if (showTimeAxis) {
      context.fillStyle = '#77858a';
      context.textBaseline = 'alphabetic';
      context.textAlign = 'left';
      context.fillText('older', left, height - 5);
      context.textAlign = 'right';
      context.fillText('now', width - right, height - 5);
    }

    if (activeHover) {
      const x = xFor(activeHover.time, width);
      context.save();
      context.strokeStyle = '#7d8b91';
      context.lineWidth = 1;
      context.setLineDash([4, 4]);
      context.beginPath();
      context.moveTo(x, top);
      context.lineTo(x, height - bottom);
      context.stroke();
      context.setLineDash([]);
      for (const item of activeHover.lines) {
        context.beginPath();
        context.arc(xFor(item.x, width), yFor(item.value, height), 4, 0, Math.PI * 2);
        context.fillStyle = item.color || '#47719b';
        context.fill();
      }
      context.restore();
    }
  });

  function move(event) {
    if (!points.length || chartWidth <= left + right) return;
    const rect = event.currentTarget.getBoundingClientRect();
    const chartX = event.clientX - rect.left;
    const ratio = Math.max(0, Math.min(1, (chartX - left) / (chartWidth - left - right)));
    const time = xMin + ratio * (xMax - xMin);
    const lines = series.map(item => {
      const nearest = item.points.filter(point => Number.isFinite(point.x) && Number.isFinite(point.y))
        .reduce((best, point) => !best || Math.abs(point.x - time) < Math.abs(best.x - time) ? point : best, null);
      return nearest ? { label: item.label, color: item.color, value: nearest.y, x: nearest.x } : null;
    }).filter(Boolean);
    hover = { ratio, time, lines };
  }
</script>

<div class="line-chart" role="group" aria-label={label}>
  <canvas bind:this={canvas} style={`height:${height}px`} aria-label={label} onpointermove={move} onpointerleave={() => hover = null}></canvas>
  {#if showLegend}
    <div class="chart-legend">
      {#each series as item, index}
        <span style={`--series-color:${seriesColor(item, index)}`}>{item.label}</span>
      {/each}
    </div>
  {/if}
  {#if hover}
    <div class="chart-tooltip" style={`left:${Math.min(90, Math.max(10, hover.ratio * 100))}%`}>
      <strong>{new Date(hover.time * 1000).toLocaleTimeString()}</strong>
      {#each hover.lines as item}
        <span style={`color:${item.color}`}>{item.label} · {formatY(item.value)}</span>
      {/each}
    </div>
  {/if}
</div>
