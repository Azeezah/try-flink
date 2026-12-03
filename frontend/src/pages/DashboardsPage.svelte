<script>
  import MetricCard from '../lib/MetricCard.svelte';
  import DataTable from '../lib/DataTable.svelte';
  import LineChart from '../lib/LineChart.svelte';
  import JobTopology from '../lib/JobTopology.svelte';
  import BufferChart from '../lib/BufferChart.svelte';
  import MinuteSelector from '../lib/MinuteSelector.svelte';

  let section = $state('application');
  let data = $state(null);
  let error = $state('');
  let kafkaHistory = $state([]);
  let flinkHistory = $state([]);
  let windowHistory = $state([]);
  let watermarkBase = $state(null);
  let selectedMinute = $state(null);
  let refreshInFlight = false;
  const tabs = [
    { id: 'application', label: 'Application' },
    { id: 'kafka', label: 'Kafka' },
    { id: 'flink', label: 'Flink execution' },
    { id: 'windowing', label: 'Windowing' },
    { id: 'fault-tolerance', label: 'Fault tolerance' },
    { id: 'correctness', label: 'Correctness' },
  ];
  const videoColumns = [
    { key: 'video', label: 'Video' },
    { key: 'sent', label: 'Delivered clicks' },
    { key: 'actual', label: 'Clicks in results' },
    { key: 'writes', label: 'Aggregate writes' },
  ];
  const correctnessColumns = [
    { key: 'video', label: 'Video' },
    { key: 'sent', label: 'Acknowledged' },
    { key: 'late', label: 'Late drops' },
    { key: 'expected', label: 'Expected' },
    { key: 'actual', label: 'Actual' },
    { key: 'writes', label: 'Output rows' },
    { key: 'status', label: 'Status' },
    { key: 'convergence_ms', label: 'Convergence' },
  ];

  async function refresh() {
    if (refreshInFlight) return;
    refreshInFlight = true;
    const requestedSection = section;
    const requestedMinute = selectedMinute;
    try {
      const query = requestedMinute == null || !['application', 'correctness'].includes(requestedSection)
        ? '' : `?minute=${requestedMinute}`;
      const response = await fetch(`/api/dashboards/${requestedSection}${query}`, { cache: 'no-store' });
      const result = await response.json();
      if (!response.ok) throw Error(result.error || 'Dashboard request failed');
      if (requestedSection !== section || requestedMinute !== selectedMinute) return;
      data = result;
      if (requestedSection === 'kafka' && result.broker?.available) {
        kafkaHistory = [...kafkaHistory, { time: result.sampled_at, ...result.broker }].filter(sample => sample.time >= result.sampled_at - 30).slice(-31);
      }
      if (requestedSection === 'flink' && result.flink?.available) {
        const rows = (result.flink.vertices || []).map(vertex => ({
          id: vertex.id,
          name: vertex.name,
          input: aggregate(vertex, 'records_in_per_second'),
          output: aggregate(vertex, 'records_out_per_second'),
        }));
        flinkHistory = [...flinkHistory, { time: result.sampled_at, rows }].filter(sample => sample.time >= result.sampled_at - 30).slice(-31);
      }
      if (requestedSection === 'windowing' && Number.isFinite(result.fake_db?.watermark_ms)) {
        if (watermarkBase == null) watermarkBase = result.fake_db.watermark_ms;
        windowHistory = [...windowHistory, { time: result.sampled_at, watermark: result.fake_db.watermark_ms }]
          .filter(sample => sample.time >= result.sampled_at - 30).slice(-31);
      }
      error = '';
    } catch (problem) {
      if (requestedSection === section && requestedMinute === selectedMinute) error = problem.message || 'Dashboard request failed';
    } finally {
      refreshInFlight = false;
      if (requestedSection !== section || requestedMinute !== selectedMinute) refresh();
    }
  }

  $effect(() => {
    section;
    selectedMinute;
    refresh();
    const timer = setInterval(refresh, 1000);
    return () => clearInterval(timer);
  });

  function fmt(value, fractionDigits = 1) {
    return value == null || !Number.isFinite(Number(value)) ? '—'
      : Number(value).toLocaleString(undefined, { maximumFractionDigits: fractionDigits });
  }
  function aggregate(vertex, field) {
    const subtasks = vertex.subtasks || [];
    const values = subtasks.map(task => task[field]);
    return subtasks.length === vertex.parallelism && values.every(value => Number.isFinite(value))
      ? values.reduce((sum, value) => sum + value, 0) : null;
  }
  function sum(rows, field) {
    if (!rows.length || rows.some(row => !Number.isFinite(row[field]))) return null;
    return rows.reduce((total, row) => total + row[field], 0);
  }
  function taskRows(flink = data?.flink) {
    return (flink?.vertices || []).flatMap(vertex => (vertex.subtasks || []).map(task => ({ operator: vertex.name, ...task })));
  }
  function watermarkRows() {
    return taskRows().map(task => ({
      operator: task.operator,
      subtask: task.subtask,
      status: task.status,
      input_watermark_utc: task.input_watermark_ms == null ? null : new Date(task.input_watermark_ms).toISOString(),
      output_watermark_utc: task.output_watermark_ms == null ? null : new Date(task.output_watermark_ms).toISOString(),
      watermark_lag_ms: task.watermark_lag_ms,
      active_windows: task.active_windows,
      late_accepted: task.late_accepted,
    }));
  }
  function changedSection(id) {
    section = id;
    data = null;
    error = '';
  }
  function selectedTime() {
    const minute = data?.comparison?.minute;
    return minute == null ? 'Latest closed minute' : new Date(minute).toISOString().slice(0, 16).replace('T', ' ') + ' UTC';
  }
  function rowsByStatus(status) { return (data?.comparison?.rows || []).filter(row => row.status === status); }
  function totalField(rows, field) {
    const values = rows.map(row => row[field]);
    return values.length && values.every(value => Number.isFinite(value)) ? values.reduce((a, b) => a + b, 0) : null;
  }
  function kafkaLag() {
    const partitions = data?.broker?.partitions || [];
    return partitions.length && partitions.every(partition => Number.isFinite(partition.lag))
      ? partitions.reduce((total, partition) => total + partition.lag, 0) : null;
  }
  function rateSeries(field, label, color) {
    return { label, color, points: kafkaHistory.map(sample => ({ x: sample.time, y: sample.broker?.[field] })) };
  }
  function recordSeries(field, suffix, color) {
    const ids = [...new Set(flinkHistory.flatMap(sample => sample.rows.map(row => row.id)))];
    return ids.flatMap(id => {
      const name = flinkHistory.flatMap(sample => sample.rows).find(row => row.id === id)?.name || id;
      return [{ label: `${name} ${suffix}`, color, points: flinkHistory.map(sample => ({
        x: sample.time,
        y: sample.rows.find(row => row.id === id)?.[field] ?? null,
      })) }];
    });
  }
  function checkpointLatest() {
    const latest = data?.flink?.checkpoints?.latest || {};
    return latest.completed || latest.restored || {};
  }
  function watermarkSeries() {
    return [{
      label: 'Sink watermark advancement',
      color: '#47719b',
      points: windowHistory.map(sample => ({ x: sample.time, y: (sample.watermark - watermarkBase) / 1000 })),
    }];
  }
</script>

<svelte:head><title>Try Flink dashboards</title></svelte:head>
<main class="shell dashboard-page">
  <header>
    <div><div class="eyebrow">Try Flink · Read-only</div><h1>Observability dashboards</h1><p>See how events move from the simulator through Kafka and Flink to FakeDB.</p></div>
    <nav class="header-links" aria-label="Monitoring tools">
      <a href="http://localhost:8081" target="_blank" rel="noreferrer">Flink UI</a>
      <a href="http://localhost:8080/overview" target="_blank" rel="noreferrer">Redpanda Console</a>
      <a href="http://localhost:8090/metrics" target="_blank" rel="noreferrer">FakeDB metrics</a>
    </nav>
  </header>

  <div class="statusbar">
    <span><strong>{data?.sampled_at ? 'Dashboard updated' : 'Waiting for a dashboard'}</strong><span class="last-updated">{data?.sampled_at ? new Date(data.sampled_at * 1000).toLocaleTimeString() : ''}</span></span>
    <div class="status-indicators" aria-label="Service status">
      {#if data?.flink}<span class="dot-label"><i class="dot" class:up={data.flink.available === true} class:down={data.flink.available === false}></i> Flink</span>{/if}
      {#if data?.broker}<span class="dot-label"><i class="dot" class:up={data.broker.available === true} class:down={data.broker.available === false}></i> Kafka metrics</span>{/if}
      {#if data?.fake_db}<span class="dot-label"><i class="dot" class:up={data.fake_db.available === true} class:down={data.fake_db.available === false}></i> FakeDB</span>{/if}
    </div>
  </div>

  <div class="tabs" role="tablist" aria-label="Observability dashboards">
    {#each tabs as tab}<button class="tab" role="tab" aria-selected={section === tab.id} onclick={() => changedSection(tab.id)}>{tab.label}</button>{/each}
  </div>

  {#if error}<section class="card" role="alert">Dashboard data unavailable · {error}</section>
  {:else if !data}<p>Loading dashboard…</p>
  {:else}
    {#if section === 'application'}
      <div class="view-heading"><div><h2>Application</h2><p>Follow click volume by video and minute, from generation to the result received by FakeDB.</p></div></div>
      <section class="grid kpis">
        <MetricCard label="Generated clicks / s" value={fmt(data.traffic?.at(-1)?.attempted)} detail="Latest simulator sample" />
        <MetricCard label="Delivered clicks" value={fmt(totalField(data.comparison?.rows || [], 'sent'))} detail="Selected event-time minute" />
        <MetricCard label="Clicks in received results" value={fmt(totalField(data.comparison?.rows || [], 'actual'))} detail="Sum of aggregate counts for this minute" />
        <MetricCard label="End-to-end latency" value={`${fmt(Math.max(...(data.comparison?.rows || []).map(row => row.convergence_ms).filter(Number.isFinite)), 0)} ms`} detail="First click generated to receipt of its aggregate · latest output" />
      </section>
      <MinuteSelector bounds={data.comparison?.minute_bounds} value={selectedMinute} onchange={value => selectedMinute = value} />
      <div class="grid two">
        <section class="card"><h3>Generated and delivered traffic</h3><LineChart label="Generated and delivered traffic" series={[
          { label: 'Expected', color: '#7464a2', points: (data.traffic || []).map(sample => ({ x: sample.time, y: sample.expected })) },
          { label: 'Attempted', color: '#a96565', points: (data.traffic || []).map(sample => ({ x: sample.time, y: sample.attempted })) },
          { label: 'Acknowledged', color: '#47719b', points: (data.traffic || []).map(sample => ({ x: sample.time, y: sample.acked })) },
        ]} /></section>
        <DataTable title="Clicks per video for the selected minute" rows={data.comparison?.rows || []} columns={videoColumns} />
      </div>
      <section class="card"><h3>Clicks in fired windows</h3><strong class="kpi-value">{fmt(data.fired_clicks)}</strong><p>Across all minutes in the current window task attempts.</p></section>
      <DataTable title="Aggregate writes" rows={data.fake_db?.available ? [{ writes_per_second_60s: data.fake_db.writes_per_second_60s, write_p50_ms: data.fake_db.write_latency_percentiles_ms?.p50, write_p95_ms: data.fake_db.write_latency_percentiles_ms?.p95, write_p99_ms: data.fake_db.write_latency_percentiles_ms?.p99 }] : []} />
    {:else if section === 'kafka'}
      <div class="view-heading"><div><h2>Kafka</h2><p>Follow production and the consumer group’s committed position in each youtube-clicks partition.</p></div><span class="sample-note">Redpanda · flink-analysis-group</span></div>
      <section class="grid kpis">
        <MetricCard label="Broker ingress" value={`${fmt(data.broker?.broker_ingress_bytes_per_second)} B/s`} detail="Produce bytes / s at Redpanda" />
        <MetricCard label="Topic records produced" value={`${fmt(data.broker?.records_produced_per_second)} /s`} detail="Change in topic end offsets per second" />
        <MetricCard label="Consumer group lag" value={fmt(kafkaLag())} detail="Log end − committed group offset" />
        <MetricCard label="Topic partitions" value={fmt(data.broker?.partitions?.length)} detail="Reported by the broker" />
      </section>
      <div class="grid two">
        <section class="card"><h3>Broker throughput</h3><LineChart label="Broker ingress and records produced" series={[
          rateSeries('broker_ingress_bytes_per_second', 'Ingress bytes / s', '#47719b'),
          rateSeries('records_produced_per_second', 'Records / s', '#a96565'),
        ]} /></section>
        <DataTable title="Partition offsets and backlog" rows={data.broker?.partitions || []} />
      </div>
      <p class="chart-note">A dash means the group has no reported commit. Commits can trail the reader.</p>
    {:else if section === 'flink'}
      <div class="view-heading"><div><h2>Flink execution</h2><p>See the job topology, parallelism, record rates, subtask utilization, and JVM memory metrics when exposed.</p></div><span class="sample-note">Flink Monitoring REST API</span></div>
      <section class="grid kpis">
        <MetricCard label="Job state" value={data.flink?.job?.state} detail={data.flink?.job?.name} />
        <MetricCard label="TaskManagers" value={fmt(data.flink?.cluster?.taskmanagers)} detail="Connected workers" />
        <MetricCard label="Available slots" value={fmt(data.flink?.cluster?.['slots-available'])} detail={`${fmt(data.flink?.cluster?.['slots-total'])} total`} />
        <MetricCard label="Source task output / s" value={fmt(aggregate(data.flink?.vertices?.[0] || {}, 'records_out_per_second'))} />
      </section>
      <div class="stack">
        <section class="card"><h3>Job topology</h3><JobTopology plan={data.flink?.plan} vertices={data.flink?.vertices || []} /></section>
        <div class="grid two">
          <section class="card"><h3>Records in and out</h3><LineChart label="Flink operator record rates" series={[...recordSeries('input', 'in / s', '#c52f36'), ...recordSeries('output', 'out / s', '#2166aa')]} /></section>
          <DataTable title="Subtask metrics" rows={taskRows()} />
        </div>
        <BufferChart flink={data.flink} sampledAt={data.sampled_at} blockedAt={data.last_db_blocked_ms == null ? null : data.last_db_blocked_ms / 1000} />
      </div>
      <div class="grid two"><DataTable title="Operator record rates" rows={data.flink?.vertices || []} /><DataTable title="Worker JVM resources" rows={data.flink?.workers || []} /></div>
    {:else if section === 'windowing'}
      <div class="view-heading"><div><h2>Windowing</h2><p>See when event-time windows fire and how the current watermark affects late clicks.</p></div><span class="sample-note">1-minute tumbling windows · 10-second watermark delay</span></div>
      <section class="grid kpis">
        <MetricCard label="Sink watermark" value={data.fake_db?.watermark_ms == null ? '—' : new Date(data.fake_db.watermark_ms).toISOString()} detail="Event time through which the sink has finished" />
        <MetricCard label="Active video windows" value={fmt(Math.max(...taskRows().map(task => task.active_windows).filter(Number.isFinite)))} />
        <MetricCard label="Late clicks accepted" value={fmt(sum(taskRows(), 'late_accepted'))} />
        <MetricCard label="Late clicks dropped" value={fmt(data.fake_db?.late_dropped)} detail="Reported to FakeDB since startup" />
      </section>
      <div class="grid two">
        <section class="card"><h3>Watermark advancement</h3><LineChart label="Sink watermark advancement in event-time seconds" series={watermarkSeries()} /><p class="chart-note">Y-axis is event-time seconds advanced since this dashboard tab opened.</p></section>
        <DataTable title="Watermarks by operator and subtask" rows={watermarkRows()} />
      </div>
      <DataTable title="Latest firing received by FakeDB" rows={data.fake_db?.window ? [data.fake_db.window] : []} />
    {:else if section === 'fault-tolerance'}
      {@const config = data.flink?.checkpoint_config || {}}
      {@const counts = data.flink?.checkpoints?.counts || {}}
      {@const latest = checkpointLatest()}
      <div class="view-heading"><div><h2>Fault tolerance</h2><p>Inspect checkpoint configuration, recent checkpoint outcomes, job restarts, and failures.</p></div><span class="sample-note">No failure injection is performed by this page</span></div>
      <section class="grid kpis">
        <MetricCard label="Checkpointing" value={config.enabled ? 'Enabled' : data.flink?.checkpoint_disabled ? 'Disabled' : 'Unknown'} detail={config.interval ? `Every ${fmt(config.interval / 1000)} s · ${config.mode || ''}` : ''} />
        <MetricCard label="Completed checkpoints" value={fmt(counts.completed)} detail={`Failed: ${fmt(counts.failed)}`} />
        <MetricCard label="Last checkpoint duration" value={latest.duration == null ? '—' : `${fmt(latest.duration)} ms`} detail={`State size: ${fmt(latest['state_size'] ?? latest['checkpointed_size'])} B`} />
        <MetricCard label="Job restarts" value={fmt(data.flink?.job?.restarts)} detail={data.flink?.job?.state} />
      </section>
      <div class="grid two"><DataTable title="Checkpoint history" rows={data.flink?.checkpoints?.history || []} /><DataTable title="Recent job exceptions" rows={data.flink?.exceptions || []} /></div>
    {:else}
      <div class="view-heading"><div><h2>Correctness</h2><p>Compare independently counted Kafka deliveries with the aggregate rows that reached FakeDB for the same run, video and minute.</p></div></div>
      <MinuteSelector bounds={data.comparison?.minute_bounds} value={selectedMinute} onchange={value => selectedMinute = value} />
      <section class="grid kpis">
        <MetricCard label="Matched groups" value={fmt(rowsByStatus('Matched').length)} detail={selectedTime()} />
        <MetricCard label="Missing groups" value={fmt(rowsByStatus('Missing output').length)} />
        <MetricCard label="Duplicate rows" value={fmt((data.comparison?.rows || []).filter(row => row.status === 'Duplicate output').length)} />
        <MetricCard label="Other discrepancies" value={fmt((data.comparison?.rows || []).filter(row => !['Matched', 'Missing output', 'Duplicate output', 'Open', 'Awaiting sink', 'Awaiting deliveries'].includes(row.status)).length)} />
      </section>
      <DataTable title="Expected and received counts" rows={data.comparison?.rows || []} columns={correctnessColumns} />
      <p>Expected clicks are acknowledged inputs minus observed late drops. Convergence measures the time from generation of the last input to receipt of a matching result or late-drop report. An event-ID checksum flags differing group membership even when click counts agree.</p>
    {/if}
  {/if}
  <footer>Read-only sampler · Requests only the selected dashboard while this browser tab is visible · High-resolution browser chart history is bounded to 30 seconds.</footer>
</main>
