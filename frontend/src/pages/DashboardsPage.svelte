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
  let recoveryState = {};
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
  const sinkStatsColumns = [
    { key: 'writes_per_second_60s', label: 'Writes / s (60 s)', format: value => fmtRate(value) },
    { key: 'write_p50_ms', label: 'Write p50 (ms)', format: value => fmt(value, 2) },
    { key: 'write_p95_ms', label: 'Write p95 (ms)', format: value => fmt(value, 2) },
    { key: 'write_p99_ms', label: 'Write p99 (ms)', format: value => fmt(value, 2) },
  ];
  const kafkaPartitionColumns = [
    { key: 'partition', label: 'Partition', format: value => fmt(value) },
    { key: 'high_watermark', label: 'High watermark', format: value => fmt(value) },
    { key: 'committed_offset', label: 'Committed offset', format: value => fmt(value) },
    { key: 'lag', label: 'Group lag', format: value => fmt(value) },
    { key: 'rate', label: 'Production / s', format: value => fmtRate(value) },
  ];
  const checkpointColumns = [
    { key: 'id', label: 'Checkpoint' },
    { key: 'status', label: 'Status' },
    { key: 'end_to_end_duration', label: 'Duration', format: value => fmtDuration(value) },
    { key: 'checkpointed_size', label: 'Size', format: value => value == null ? '—' : `${fmt(value / 1048576, 2)} MB` },
    { key: 'trigger_timestamp', label: 'Trigger time', format: value => fmtTimestamp(value) },
  ];
  const exceptionColumns = [
    { key: 'timestamp', label: 'Time', format: value => fmtTimestamp(value) },
    { key: 'task', label: 'Task' },
    { key: 'exception_text', label: 'Exception' },
  ];
  const recoveryColumns = [
    { key: 'restored_checkpoint', label: 'Restored checkpoint' },
    { key: 'restore_time', label: 'Restore time' },
    { key: 'restarting_time', label: 'Total restarting time' },
    { key: 'all_tasks_running', label: 'Failure to all tasks running' },
    { key: 'source_caught_up', label: 'Failure to zero source backlog' },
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
        kafkaHistory = [...kafkaHistory, { time: result.sampled_at, ...result.broker }].filter(sample => sample.time >= result.sampled_at - 30).slice(-300);
      }
      if (requestedSection === 'flink' && result.flink?.available) {
        const rows = (result.flink.vertices || []).map(vertex => ({
          id: vertex.id,
          name: vertex.name,
          input: aggregate(vertex, 'records_in_per_second'),
          output: aggregate(vertex, 'records_out_per_second'),
        }));
        flinkHistory = [...flinkHistory, { time: result.sampled_at, rows }].filter(sample => sample.time >= result.sampled_at - 30).slice(-300);
      }
      if (requestedSection === 'windowing' && Number.isFinite(result.fake_db?.watermark_ms)) {
        if (watermarkBase == null) watermarkBase = result.fake_db.watermark_ms;
        windowHistory = [...windowHistory, { time: result.sampled_at, watermark: result.fake_db.watermark_ms }]
          .filter(sample => sample.time >= result.sampled_at - 30).slice(-300);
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
    const timer = setInterval(refresh, 100);
    return () => clearInterval(timer);
  });

  function fmt(value, fractionDigits = 0) {
    return value == null || !Number.isFinite(Number(value)) ? '—'
      : Number(value).toLocaleString(undefined, { minimumFractionDigits: fractionDigits, maximumFractionDigits: fractionDigits });
  }
  function fmtRate(value, fractionDigits = 1) { return value == null ? '—' : `${fmt(value, fractionDigits)}/s`; }
  function fmtBytes(value) {
    if (value == null) return '—';
    const units = ['B/s', 'KB/s', 'MB/s', 'GB/s'];
    let number = Number(value), unit = 0;
    while (Math.abs(number) >= 1024 && unit < units.length - 1) { number /= 1024; unit += 1; }
    return `${fmt(number, 1)} ${units[unit]}`;
  }
  function fmtDuration(value) { return value == null || !Number.isFinite(Number(value)) ? '—' : `${fmt(Number(value) / 1000, 2)} s`; }
  function fmtTimestamp(value) {
    if (value == null || !Number.isFinite(Number(value)) || Math.abs(Number(value)) > 8640000000000000) return '—';
    const date = new Date(Number(value));
    return Number.isNaN(date.getTime()) ? '—' : date.toLocaleString();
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
  function endToEndLatency() {
    const window = data?.fake_db?.window;
    return window?.generated_ms && window.run_id === data?.comparison?.run
      ? fmtDuration(window.received_ms - window.generated_ms)
      : '—';
  }
  function kafkaLag() {
    const partitions = data?.broker?.partitions || [];
    return partitions.length && partitions.every(partition => Number.isFinite(partition.lag))
      ? partitions.reduce((total, partition) => total + partition.lag, 0) : null;
  }
  function brokerIngressSeries() {
    return [{ label: 'Ingress bytes / s', color: '#527ba2', points: kafkaHistory.map(sample => ({ x: sample.time, y: sample.broker_ingress_bytes_per_second })) }];
  }
  function partitionRateSeries() {
    const partitions = [...new Set(kafkaHistory.flatMap(sample => (sample.partitions || []).map(row => String(row.partition))))]
      .sort((a, b) => Number(a) - Number(b));
    const colors = ['#527ba2', '#b26767', '#6d9b78', '#9b83bd'];
    return partitions.map((partition, index) => ({
      label: `Partition ${partition}`,
      color: colors[index % colors.length],
      points: kafkaHistory.map(sample => ({
        x: sample.time,
        y: sample.partitions?.find(row => String(row.partition) === partition)?.rate ?? null,
      })),
    }));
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
  function exceptionRows() {
    return (data?.flink?.exceptions || []).map(item => ({
      timestamp: item.timestamp,
      task: item.task || '—',
      exception_text: item.exception || item['root-exception'] || '—',
    }));
  }
  function recoveryRows() {
    const flink = data?.flink || {}, job = flink.job || {}, exceptions = flink.exceptions || [];
    const latest = flink.checkpoints?.latest || {}, restored = latest.restored;
    const failedAt = Math.max(0, ...exceptions.map(item => item.timestamp || 0));
    const now = (data?.sampled_at || 0) * 1000;
    if (job.id !== recoveryState.job || failedAt !== recoveryState.failedAt) {
      const observed = failedAt > 0 && (job.state === 'RESTARTING' ||
        (recoveryState.job === job.id && failedAt >= recoveryState.sampledAt));
      recoveryState = { job: job.id, failedAt, observed };
    }
    recoveryState.sampledAt = now;
    if (recoveryState.observed && job.state === 'RUNNING' && flink.vertices?.length &&
        flink.vertices.every(vertex => vertex.status === 'RUNNING')) {
      recoveryState.resumed ??= now - failedAt;
      if (job.source_pending === 0) recoveryState.caughtUp ??= now - failedAt;
    }
    const waiting = failedAt ? 'Waiting for an observed recovery' : 'No failure observed';
    return [{
      restored_checkpoint: restored?.id ?? '—',
      restore_time: fmtTimestamp(restored?.restore_timestamp),
      restarting_time: fmtDuration(job.restarting_ms),
      all_tasks_running: recoveryState.resumed == null ? waiting : fmtDuration(recoveryState.resumed),
      source_caught_up: recoveryState.caughtUp == null ? waiting : fmtDuration(recoveryState.caughtUp),
    }];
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
        <MetricCard label="Generated clicks / s" value={fmtRate(data.traffic?.at(-1)?.attempted)} detail="Latest simulator sample" />
        <MetricCard label="Delivered clicks" value={data.comparison?.minute == null ? '—' : fmt(totalField(data.comparison?.rows || [], 'sent'))} detail="Selected event-time minute" />
        <MetricCard label="Clicks in received results" value={data.comparison?.comparable ? fmt(totalField(data.comparison?.rows || [], 'actual')) : '—'} detail="Sum of aggregate counts for this minute" />
        <MetricCard label="End-to-end latency" value={endToEndLatency()} detail="First click generated to receipt of its aggregate · latest output" />
      </section>
      <MinuteSelector bounds={data.comparison?.minute_bounds} value={selectedMinute} onchange={value => selectedMinute = value} />
      <div class="grid two">
        <section class="card"><h3>Generated and delivered traffic</h3><LineChart label="Generated and delivered traffic" series={[
          { label: 'Expected', color: '#9b83bd', points: (data.traffic || []).map(sample => ({ x: sample.time, y: sample.expected })) },
          { label: 'Producer attempted', color: '#b26767', points: (data.traffic || []).map(sample => ({ x: sample.time, y: sample.attempted })) },
          { label: 'Kafka acknowledged', color: '#527ba2', points: (data.traffic || []).map(sample => ({ x: sample.time, y: sample.acked })) },
        ]} /></section>
        <DataTable title="Clicks per video for the selected minute" rows={data.comparison?.rows || []} columns={videoColumns} />
      </div>
      <section class="card"><h3>Clicks in fired windows</h3><strong class="kpi-value">{fmt(data.fired_clicks)}</strong><p>Across all minutes in the current window task attempts.</p></section>
      <DataTable title="Aggregate writes" columns={sinkStatsColumns} rows={data.fake_db?.available ? [{ writes_per_second_60s: data.fake_db.writes_per_second_60s, write_p50_ms: data.fake_db.write_latency_percentiles_ms?.p50, write_p95_ms: data.fake_db.write_latency_percentiles_ms?.p95, write_p99_ms: data.fake_db.write_latency_percentiles_ms?.p99 }] : []} empty="FakeDB is unavailable." />
    {:else if section === 'kafka'}
      <div class="view-heading"><div><h2>Kafka</h2><p>Follow production and the consumer group’s committed position in each youtube-clicks partition.</p></div><span class="sample-note">Redpanda · flink-analysis-group</span></div>
      <section class="grid kpis">
        <MetricCard label="Broker ingress" value={fmtBytes(data.broker?.broker_ingress_bytes_per_second)} detail="Produce bytes / s at Redpanda" />
        <MetricCard label="Topic records produced" value={fmtRate(data.broker?.records_produced_per_second)} detail="Change in topic end offsets per second" />
        <MetricCard label="Consumer group lag" value={fmt(kafkaLag())} detail="Log end − committed group offset" />
        <MetricCard label="Topic partitions" value={fmt(data.broker?.partitions?.length)} detail="Reported by the broker" />
      </section>
      <div class="grid two">
        <section class="card"><h3>Broker throughput</h3><LineChart label="Broker ingress chart" series={brokerIngressSeries()} /></section>
        <DataTable title="Partition offsets and backlog" columns={kafkaPartitionColumns} rows={data.broker?.partitions || []} empty={data.broker?.available ? 'Waiting for partition offsets.' : 'Redpanda is unavailable.'} note="A dash means the group has no reported commit. Commits can trail the reader." />
        <section class="card"><h3>Produced records by partition</h3><LineChart label="Partition production chart" series={partitionRateSeries()} /><p class="chart-note">Records / s are derived from successive broker end offsets while this dashboard is open.</p></section>
      </div>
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
      {@const checkpoints = data.flink?.checkpoints || {}}
      {@const counts = checkpoints.counts || {}}
      {@const latest = checkpoints.latest || {}}
      {@const completed = latest.completed || {}}
      {@const interval = config.interval ?? config.checkpointInterval ?? config['checkpoint-interval']}
      {@const periodic = Number(interval) > 0 && Number(interval) < 2**63}
      {@const enabled = periodic || Number(counts.total || 0) > 0}
      {@const unknown = !data.flink?.checkpoints && !data.flink?.checkpoint_config && !data.flink?.checkpoint_disabled}
      <div class="view-heading"><div><h2>Fault tolerance</h2><p>Inspect checkpoint configuration, recent checkpoint outcomes, job restarts, and failures.</p></div><span class="sample-note">No failure injection is performed by this page</span></div>
      <section class="grid kpis">
        <MetricCard label="Checkpointing" value={!data.flink?.job?.id ? (data.flink?.available ? 'No job' : 'Unavailable') : enabled ? 'Enabled' : unknown ? 'Unknown' : 'Disabled'} detail={periodic ? `Interval: ${fmtDuration(interval)}` : 'No interval configured'} />
        <MetricCard label="Completed checkpoints" value={fmt(counts.completed)} detail={`Failed: ${fmt(counts.failed)}`} />
        <MetricCard label="Last checkpoint duration" value={fmtDuration(completed.end_to_end_duration)} detail={`Size: ${completed.checkpointed_size == null ? '—' : `${fmt(completed.checkpointed_size / 1048576, 2)} MB`}`} />
        <MetricCard label="Job restarts" value={fmt(data.flink?.job?.restarts)} detail={data.flink?.job?.state} />
      </section>
      <div class="grid two">
        <DataTable title="Checkpoint history" rows={(checkpoints.history || []).slice(0, 12)} columns={checkpointColumns} empty={enabled ? 'No checkpoint attempts yet.' : unknown ? 'Checkpoint metrics unavailable.' : 'Checkpointing is disabled.'} />
        <DataTable title="Recent job exceptions" rows={exceptionRows()} columns={exceptionColumns} empty="No recent job exceptions." />
      </div>
      <DataTable title="Latest restore and recovery" rows={recoveryRows()} columns={recoveryColumns} />
      {#if !enabled && !unknown && data.flink?.available && data.flink?.job?.id}
        <div class="notice" style="margin-top:14px"><strong>Checkpointing is disabled for the current job.</strong> There is no checkpoint history or restored checkpoint to graph yet. This view will populate after checkpoint settings and the worker-failure experiment are enabled.</div>
      {/if}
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
  <footer>Read-only sampler · Requests only the selected dashboard while this browser tab is visible · Up to 10 samples per second · High-resolution browser chart history is bounded to 30 seconds.</footer>
</main>
