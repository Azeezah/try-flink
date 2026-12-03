<script>
  import LineChart from './LineChart.svelte';
  import { taskBuffers } from './taskBuffers.js';

  let { flink = {}, sampledAt = null, blockedAt = null } = $props();
  let history = $state([]);
  let latestRows = $derived(history.at(-1)?.rows || []);
  let maxBytes = $derived(Math.max(1024, ...history.flatMap(sample => sample.rows.flatMap(row => [row.in, row.out].filter(Number.isFinite)))));
  let scale = $derived(maxBytes > 0 ? 2 ** Math.ceil(Math.log2(maxBytes)) : 1024);
  const fmt = value => !Number.isFinite(value) ? '—' : value > 0 && value < 1024
    ? `${value.toLocaleString(undefined, { maximumFractionDigits: 1 })} B`
    : `${(value / 1024).toLocaleString(undefined, { maximumFractionDigits: 1 })} KiB`;
  const formatBytes = value => value > 0 && value < 1024 ? `${value.toLocaleString(undefined, { maximumFractionDigits: 1 })} B`
    : `${(value / 1024).toLocaleString(undefined, { maximumFractionDigits: 1 })} KiB`;
  const count = value => Number.isFinite(value) ? `${value.toLocaleString()} queued network buffers` : 'buffer count unavailable';

  $effect(() => {
    const rows = taskBuffers(flink);
    if (sampledAt == null || !rows.length) return;
    const time = Number(sampledAt);
    if (!Number.isFinite(time) || history.at(-1)?.time === time) return;
    history = [...history, { time, rows }].filter(sample => sample.time >= time - 30).slice(-31);
  });

  function seriesFor(id) {
    const all = history.flatMap(sample => sample.rows.filter(row => row.id === id).map(row => ({ sample, row })));
    const latest = latestRows.find(row => row.id === id);
    return [
      ...(latest && 'in' in latest ? [{ label: 'In buffer', color: '#c52f36', points: all.map(({ sample, row }) => ({ x: sample.time, y: row.in })) }] : []),
      ...(latest && 'out' in latest ? [{ label: 'Out buffer', color: '#2166aa', points: all.map(({ sample, row }) => ({ x: sample.time, y: row.out })) }] : []),
    ];
  }
</script>

<section class="card buffer-card">
  <div class="buffer-card-heading">
    <div><h2>In and out buffers by task</h2><p>Queued bytes and network-buffer counts from Flink · one network buffer can hold multiple records</p></div>
    <div class="buffer-legend"><span class="buffer-in">In buffer</span><span class="buffer-out">Out buffer</span></div>
  </div>
  {#if latestRows.length}
    {#each latestRows as row (row.id)}
      {@const series = seriesFor(row.id)}
      <div class="buffer-row">
        <div class="buffer-task"><strong>{row.name}</strong>{#if row.name === 'Kafka source'}<small>Flink reader</small>{/if}</div>
        <div class="buffer-plot">
          <LineChart
            label={`${row.name} input and output buffers`}
            {series}
            height={92}
            yMax={scale}
            yFormat={formatBytes}
            showTimeAxis={false}
            showLegend={false}
            markers={row.id === latestRows[0]?.id && blockedAt != null ? [{ x: blockedAt, label: 'FakeDB blocked' }] : []}
          />
          <div class="buffer-time"><span>30 s ago</span><span>Now</span></div>
        </div>
        <div class="buffer-now">
          {#if 'in' in row}<div class="buffer-measure"><strong class="buffer-in">In {fmt(row.in)}</strong><small>{count(row.inBuffers)}</small></div>{/if}
          {#if 'out' in row}<div class="buffer-measure"><strong class="buffer-out">Out {fmt(row.out)}</strong><small>{count(row.outBuffers)}</small></div>{/if}
          {#if !('in' in row) && !('out' in row)}<span>—</span>{/if}
        </div>
      </div>
    {/each}
  {:else}
    <p class="muted">Waiting for Flink task buffer metrics.</p>
  {/if}
</section>
