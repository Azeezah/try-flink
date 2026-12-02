<script>
  import LineChart from '../lib/LineChart.svelte';
  import TimeRangePicker from '../lib/TimeRangePicker.svelte';
  import { decodeTraffic } from '../lib/decodeTraffic.js';

  let status = $state({ message: 'Checking status…', running: false, paused: false, speed: 120 });
  let traffic = $state([]);
  let historyData = $state(null);
  let rangeMode = $state('live');
  let rangeLoading = $state(false);
  let error = $state('');
  let pending = $state(false);
  let rangeRequest = 0;
  const speeds = [1, 60, 120, 1000, 5000, 10000];
  let latestRate = $derived.by(() => {
    if (rangeMode !== 'live') return historyData?.series?.acked?.at(-1)?.value ?? null;
    const samples = traffic.slice(-10);
    return samples.length ? Math.round(samples.reduce((total, sample) => total + sample.acked, 0) / samples.length) : null;
  });
  let chartSeries = $derived.by(() => {
    const definitions = [
      { key: 'expected', label: 'Expected RPS', color: '#7464a2' },
      { key: 'attempted', label: 'Attempted RPS', color: '#a96565' },
      { key: 'acked', label: 'Acknowledged RPS', color: '#47719b' },
    ];
    if (rangeMode !== 'live') {
      return definitions.map(series => ({
        ...series,
        points: (historyData?.series?.[series.key] || []).map(point => ({ x: point.time, y: point.value })),
      }));
    }
    return definitions.map(series => ({
      ...series,
      points: traffic.map(sample => ({ x: sample.time, y: sample[series.key] })),
    }));
  });
  let rangeCaption = $derived.by(() => {
    if (rangeMode === 'live') return 'Kafka delivery rate · last 15 minutes';
    if (!historyData?.sample_count || historyData.start == null || historyData.end == null) return 'No samples in this time range';
    const start = new Date(historyData.start * 1000).toLocaleString();
    const end = new Date(historyData.end * 1000).toLocaleString();
    return `${start} to ${end} · ${historyData.sample_count.toLocaleString()} samples summarized`;
  });

  async function post(path, body = {}) {
    pending = true;
    try {
      const response = await fetch(path, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(body),
      });
      const result = await response.json();
      if (!response.ok) throw Error(result.error || result.message || 'Request failed');
      status = result;
      error = '';
    } catch (problem) {
      error = problem.message || 'Request failed';
    } finally {
      pending = false;
    }
  }

  async function refresh() {
    try {
      const statusResponse = await fetch('/api/status', { cache: 'no-store' });
      if (!statusResponse.ok) throw Error('Could not read simulator status');
      status = await statusResponse.json();
      if (rangeMode !== 'live') return;
      const trafficResponse = await fetch('/api/traffic', { cache: 'no-store' });
      if (!trafficResponse.ok) throw Error('Could not read traffic samples');
      traffic = decodeTraffic(await trafficResponse.arrayBuffer()).slice(-900);
      error = '';
    } catch (problem) {
      status.message = 'Backend unavailable';
      error = problem.message || 'Backend unavailable';
    }
  }

  async function loadRange(range) {
    rangeRequest += 1;
    const requestId = rangeRequest;
    if (range.mode === 'live') {
      rangeMode = 'live';
      historyData = null;
      rangeLoading = false;
      error = '';
      refresh();
      return;
    }

    rangeMode = range.mode;
    rangeLoading = true;
    historyData = null;
    error = '';
    const query = new URLSearchParams({ points: '600' });
    if (range.mode === 'window') query.set('window', String(range.seconds));
    else {
      if (!Number.isFinite(range.start) || !Number.isFinite(range.end) || range.start > range.end) {
        rangeLoading = false;
        error = 'Choose a valid start and end time.';
        return;
      }
      query.set('start', String(range.start / 1000));
      query.set('end', String(range.end / 1000));
    }

    try {
      const response = await fetch(`/api/traffic/history?${query}`, { cache: 'no-store' });
      const result = await response.json();
      if (!response.ok) throw Error(result.error || 'Could not load this time range');
      if (requestId === rangeRequest) {
        historyData = result;
        error = '';
      }
    } catch (problem) {
      if (requestId === rangeRequest) error = problem.message || 'Could not load this time range';
    } finally {
      if (requestId === rangeRequest) rangeLoading = false;
    }
  }

  refresh();
  const timer = setInterval(refresh, 2000);
  $effect(() => () => clearInterval(timer));
</script>

<svelte:head><title>Traffic controls · Try Flink</title></svelte:head>
<h1>Traffic controls</h1>
<section class="card controls">
  <div class="button-row" aria-label="Simulation controls">
    <button disabled={pending} onclick={() => status.running
      ? post('/api/traffic', { paused: !status.paused })
      : post('/api/start')}>
      {status.running && !status.paused ? 'Pause traffic' : status.running ? 'Resume traffic' : 'Start everything'}
    </button>
    <button disabled={pending} onclick={() => post('/api/stop')}>Stop</button>
    <button disabled={pending} onclick={() => post('/api/restart')}>Restart</button>
  </div>
  <label class="speed-select">Simulated time speed
    <select value={status.speed} disabled={pending} onchange={event => post('/api/speed', { speed: Number(event.currentTarget.value) })}>
      {#each speeds as speed}<option value={speed}>{speed}×</option>{/each}
    </select>
  </label>
  <p class="row status-row"><span class:live={status.running && !status.paused} class:paused={status.running && status.paused} class="dot"></span>{status.message}</p>
  {#if error}<p role="alert">{error}</p>{/if}
</section>

<section class="card traffic-card">
  <div class="traffic-heading"><strong>{latestRate == null ? 'Waiting for samples' : `${Math.round(latestRate)} RPS`}</strong><span>{rangeCaption}</span></div>
  <TimeRangePicker onchange={loadRange} />
  {#if rangeLoading}<p class="muted">Loading selected range…</p>{/if}
  <LineChart label="Expected, attempted, and acknowledged Kafka messages per second" series={chartSeries} height={260} />
  <div class="legend"><span class="expected">Expected RPS</span><span class="attempted">Attempted RPS</span><span class="acked">Acknowledged RPS</span></div>
  {#if rangeMode !== 'live'}<p class="chart-note">Wide ranges return at most 1,200 min/max samples per line; hovering reports the original sampled value.</p>{/if}
</section>
