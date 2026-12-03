<script>
  import { onMount } from 'svelte';
  import LineChart from '../lib/LineChart.svelte';
  import { decodeTraffic } from '../lib/decodeTraffic.js';

  let status = $state({ message: 'Checking status…', running: false, paused: false, speed: 120 });
  let samples = $state([]);
  let pending = $state(false);
  let error = $state('');
  const speeds = [1, 60, 120, 1000, 5000, 10000];
  let currentRate = $derived.by(() => {
    const recent = samples.slice(-10);
    return recent.length ? Math.round(recent.reduce((total, sample) => total + sample.acked, 0) / recent.length) : null;
  });
  let trafficSeries = $derived([
    { label: 'Expected RPS', color: '#7464a2', points: samples.map(sample => ({ x: sample.time, y: sample.expected })) },
    { label: 'Attempted RPS', color: '#a96565', points: samples.map(sample => ({ x: sample.time, y: sample.attempted })) },
    { label: 'Acknowledged RPS', color: '#47719b', points: samples.map(sample => ({ x: sample.time, y: sample.acked })) },
  ]);

  async function refresh() {
    try {
      const [statusResponse, trafficResponse] = await Promise.all([
        fetch('/api/status', { cache: 'no-store' }),
        fetch('/api/traffic', { cache: 'no-store' }),
      ]);
      if (!statusResponse.ok || !trafficResponse.ok) throw Error('Could not read simulator status');
      status = await statusResponse.json();
      samples = decodeTraffic(await trafficResponse.arrayBuffer()).slice(-900);
      error = '';
    } catch (problem) {
      error = problem.message || 'Could not read simulator status';
    }
  }

  async function post(path, body = {}) {
    pending = true;
    try {
      const response = await fetch(path, {
        method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify(body),
      });
      const result = await response.json();
      if (!response.ok) throw Error(result.error || result.message || 'Request failed');
      status = result;
      error = '';
      await refresh();
    } catch (problem) {
      error = problem.message || 'Request failed';
    } finally {
      pending = false;
    }
  }

  onMount(() => {
    refresh();
    const timer = setInterval(refresh, 2000);
    return () => clearInterval(timer);
  });
</script>

<svelte:head><title>Traffic controls · Try Flink</title></svelte:head>
<main class="traffic-page">
  <div class="controls" aria-label="Simulation controls">
    <button class="control play" disabled={pending} aria-label={status.running && !status.paused ? 'Pause traffic' : status.running ? 'Resume traffic' : 'Start everything'} onclick={() => status.running ? post('/api/traffic', { paused: !status.paused }) : post('/api/start')}>
      {#if status.running && !status.paused}<span class="icon pause-icon"></span>{:else}<span class="icon play-icon"></span>{/if}
    </button>
    <button class="control stop" disabled={pending} aria-label="Stop everything" onclick={() => post('/api/stop')}><span class="icon stop-icon"></span></button>
    <button class="control restart" disabled={pending} aria-label="Restart everything" onclick={() => post('/api/restart')}>
      <svg class="restart-icon" viewBox="0 0 512 512" aria-hidden="true"><path d="M48.5 224H40c-13.3 0-24-10.7-24-24V72c0-9.7 5.8-18.5 14.8-22.2s19.3-1.7 26.2 5.2L98.6 96.6c87.6-86.5 228.7-86.2 315.8 1 87.5 87.5 87.5 229.3 0 316.8s-229.3 87.5-316.8 0c-12.5-12.5-12.5-32.8 0-45.3s32.8-12.5 45.3 0c62.5 62.5 163.8 62.5 226.3 0s62.5-163.8 0-226.3c-62.2-62.2-162.7-62.5-225.3-1L185 183c6.9 6.9 8.9 17.2 5.2 26.2s-12.5 14.8-22.2 14.8H48.5z" fill="currentColor"/></svg>
    </button>
  </div>

  <div class="speed-wrap">
    <label for="speed" hidden>Simulated time speed</label>
    <select id="speed" aria-label="Simulated time speed" value={status.speed} disabled={pending} onchange={event => post('/api/speed', { speed: Number(event.currentTarget.value) })}>
      {#each speeds as speed}<option value={speed}>{speed}×</option>{/each}
    </select>
    <span class="chevron"></span>
  </div>

  <div class="status"><span class="dot" class:live={status.running && !status.paused} class:paused={status.running && status.paused}></span><span>{status.message}</span></div>

  <section class="traffic" aria-label="Kafka traffic">
    <div class="traffic-heading"><strong>{currentRate == null ? 'Waiting for samples' : `${currentRate} RPS`}</strong><span>Kafka delivery rate · last 15 minutes</span></div>
    <div class="traffic-chart">
      <LineChart label="Kafka traffic rate chart" series={trafficSeries} height={260} showTimeAxis={false} showLegend={false} yFormat={value => Number(value.toFixed(1)).toLocaleString()} />
    </div>
    <div class="legend"><span class="expected">Expected RPS</span><span class="attempted">Attempted RPS</span><span class="acked">Acknowledged RPS</span></div>
  </section>
  {#if error}<div class="toast show" role="alert">{error}</div>{/if}
</main>

<style>
  .traffic-page { min-height:100vh; display:flex; flex-direction:column; align-items:center; justify-content:center; padding:32px 20px 52px; background:#fff; color:#252a2d; font:15px/1.4 system-ui,-apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif; }
  .controls { display:flex; align-items:center; gap:22px; }
  button { border:0; cursor:pointer; font:inherit; transition:transform .12s ease,filter .12s ease; }
  button:hover { filter:brightness(.97); transform:translateY(-1px); }
  button:active { transform:translateY(1px); }
  button:disabled { opacity:.45; cursor:wait; transform:none; }
  .control { width:104px; height:104px; border-radius:22px; display:grid; place-items:center; }
  .play { background:#dceeff; color:#47719b; }.stop { background:#ffe3e3; color:#a96565; }.restart { background:#eee8ff; color:#7464a2; }
  .icon { display:block; position:relative; width:42px; height:42px; }
  .play-icon { width:0; height:0; border-top:20px solid transparent; border-bottom:20px solid transparent; border-left:29px solid currentColor; margin-left:7px; }
  .pause-icon::before,.pause-icon::after { content:""; position:absolute; top:3px; width:9px; height:36px; border-radius:2px; background:currentColor; }
  .pause-icon::before { left:8px; }.pause-icon::after { right:8px; }
  .stop-icon { width:33px; height:33px; border-radius:4px; background:currentColor; }
  .restart-icon { width:45px; height:45px; display:block; transform:rotate(90deg); }
  .speed-wrap { margin-top:42px; position:relative; }
  select { appearance:none; width:272px; height:72px; border:2px solid #aeb5b7; border-radius:18px; padding:0 60px 0 28px; background:#fff; color:#252a2d; font:28px/1 system-ui,sans-serif; text-align:center; text-align-last:center; cursor:pointer; }
  select:disabled { opacity:.6; cursor:wait; }
  .chevron { pointer-events:none; position:absolute; right:26px; top:25px; width:18px; height:18px; border-right:2px solid #71787b; border-bottom:2px solid #71787b; transform:rotate(45deg); }
  .status { display:flex; align-items:center; gap:9px; margin-top:30px; color:#7d8588; font-size:14px; }
  .dot { width:9px; height:9px; border-radius:50%; background:#e48b8b; }.dot.live { background:#72bd8c; }.dot.paused { background:#e2b66f; }
  .traffic { width:min(860px,100%); margin-top:48px; }
  .traffic-heading { display:flex; align-items:baseline; gap:12px; color:#7d8588; }
  .traffic-heading strong { color:#252a2d; font-size:24px; font-weight:600; }.traffic-heading span { font-size:14px; }
  .traffic-chart { width:100%; margin-top:12px; border:1px solid #d9dfe0; border-radius:12px; background:#fcfdfd; }
  :global(.traffic-chart .line-chart) { min-height:0; margin-top:0; }
  .legend { display:flex; gap:18px; margin-top:9px; color:#7d8588; font-size:13px; }
  .legend span::before { content:""; display:inline-block; width:18px; height:3px; margin:0 6px 3px 0; border-radius:2px; background:currentColor; }
  .expected { color:#7464a2; }.acked { color:#47719b; }.attempted { color:#a96565; }
  .toast { position:fixed; right:20px; bottom:20px; max-width:calc(100vw - 40px); padding:11px 15px; border:1px solid #d9dfe0; border-radius:10px; background:#fff; color:#7d8588; box-shadow:0 8px 25px #26343b16; }
  @media(max-width:560px) { .controls { gap:12px; }.control { width:84px;height:84px;border-radius:18px; }.play-icon { border-top-width:16px;border-bottom-width:16px;border-left-width:23px; }.pause-icon::before,.pause-icon::after { height:30px;top:6px; }.stop-icon { width:28px;height:28px; }.restart-icon { transform:scale(.85) rotate(90deg); } }
</style>
