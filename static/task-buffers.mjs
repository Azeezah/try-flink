const directions = [
  {key: 'out', label: 'Out', color: '#2166aa'},
  {key: 'in', label: 'In', color: '#c52f36'},
];

// A running traffic experiment can outlive the dashboard process version that
// started it. Use Flink's REST endpoint when the snapshot omits queue gauges.
export async function loadMissingQueueSizes(flink, restUrl, fetchMetrics = fetch) {
  if (!flink?.job?.id) return;
  async function loadSubtask(vertex, task) {
    if ('input_queue_bytes' in task || 'output_queue_bytes' in task) return;
    const path = `/jobs/${encodeURIComponent(flink.job.id)}/vertices/${encodeURIComponent(vertex.id)}/subtasks/${task.subtask}/metrics`;
    const url = new URL(path, restUrl);
    url.searchParams.set('get', 'buffers.inputQueueSize,buffers.outputQueueSize');
    try {
      const response = await fetchMetrics(url, {cache: 'no-store', signal: AbortSignal.timeout(750)});
      if (!response.ok) return;
      for (const {id, value} of await response.json()) {
        if (value == null || value === '' || !Number.isFinite(Number(value))) continue;
        if (id === 'buffers.inputQueueSize') task.input_queue_bytes = Number(value);
        if (id === 'buffers.outputQueueSize') task.output_queue_bytes = Number(value);
      }
    } catch {
      // A failed read leaves a gap for this subtask.
    }
  }
  await Promise.all((flink.vertices || []).flatMap(v => (v.subtasks || []).map(t => loadSubtask(v, t))));
}

function totalBytes(vertex, field) {
  const tasks = vertex.subtasks || [];
  const bytes = tasks.map(task => task[field]);
  return tasks.length && tasks.length === vertex.parallelism && bytes.every(n => Number.isFinite(n) && n >= 0)
    ? bytes.reduce((sum, n) => sum + n, 0) : null;
}

export function taskBuffers(flink) {
  const vertices = flink.vertices || [];
  const consumers = new Map(vertices.map(v => [v.id, new Set()]));
  const outputs = new Map(vertices.map(v => [v.id, totalBytes(v, 'output_queue_bytes')]));
  for (const vertex of vertices) {
    for (const id of vertex.inputs || []) consumers.get(id)?.add(vertex.id);
  }
  return new Map(vertices.map(vertex => {
    const inputs = [...new Set(vertex.inputs || [])];
    let name = vertex.name.split(' -> ')[0];
    if (name.startsWith('Source: youtube_inbound_stream')) name = 'Kafka source';
    if (name === 'Clicks per video per minute') name = 'Window aggregation';
    if (name === 'Sink: FakeDB') name = 'FakeDB sink';
    const row = {name};
    if (inputs.length) {
      // Local channels pull directly from their producer's queue. Sum each upstream
      // vertex once, even when its main and side outputs both feed this task.
      if (flink.cluster?.taskmanagers === 1 && inputs.every(id => consumers.get(id)?.size === 1)) {
        const bytes = inputs.map(id => outputs.get(id));
        row.in = bytes.every(Number.isFinite) ? bytes.reduce((sum, n) => sum + n, 0) : null;
      } else {
        row.in = totalBytes(vertex, 'input_queue_bytes');
      }
    }
    if (consumers.get(vertex.id).size) row.out = outputs.get(vertex.id);
    return [vertex.id, row];
  }));
}

const historyMs = 30_000;
function formatBytes(bytes) {
  if (!Number.isFinite(bytes)) return '—';
  if (bytes > 0 && bytes < 1024) return bytes.toLocaleString() + ' B';
  return (bytes / 1024).toLocaleString(undefined, {maximumFractionDigits: 1}) + ' KiB';
}

function drawRow(canvas, history, id, scale, blockedAt, firstRow) {
  const width = canvas.clientWidth, height = canvas.clientHeight, ratio = window.devicePixelRatio || 1;
  if (!width || !height) return;
  if (canvas.width !== Math.round(width * ratio)) canvas.width = Math.round(width * ratio);
  if (canvas.height !== Math.round(height * ratio)) canvas.height = Math.round(height * ratio);
  const ctx = canvas.getContext('2d');
  ctx.setTransform(ratio, 0, 0, ratio, 0, 0);
  ctx.clearRect(0, 0, width, height);
  const left = 65, right = width - 6, top = 19, bottom = height - 7;
  const end = history.at(-1).time, start = end - historyMs;
  const x = time => left + (time - start) / historyMs * (right - left);
  const y = bytes => bottom - (bottom - top) * bytes / scale;
  ctx.font = '11px system-ui';
  ctx.textAlign = 'right';
  ctx.fillStyle = '#58666d';
  ctx.strokeStyle = '#dae1e4';
  ctx.lineWidth = 1;
  for (const bytes of [0, scale]) {
    ctx.fillText(formatBytes(bytes), left - 7, y(bytes) + 3);
    ctx.beginPath(); ctx.moveTo(left, y(bytes)); ctx.lineTo(right, y(bytes)); ctx.stroke();
  }
  if (Number.isFinite(blockedAt) && blockedAt >= start && blockedAt <= end) {
    const mark = x(blockedAt);
    ctx.strokeStyle = '#657177';
    ctx.setLineDash([3, 3]);
    ctx.beginPath(); ctx.moveTo(mark, top - 3); ctx.lineTo(mark, bottom); ctx.stroke();
    ctx.setLineDash([]);
    if (firstRow) {
      ctx.textAlign = 'left';
      ctx.fillText('FakeDB blocked', Math.max(left, Math.min(mark, right - ctx.measureText('FakeDB blocked').width)), 12);
    }
  }
  for (const {key, color} of directions) {
    const latest = history.at(-1).buffers.get(id);
    if (!(key in latest)) continue;
    ctx.strokeStyle = ctx.fillStyle = color;
    ctx.lineWidth = 2.5;
    // Keep both colors visible where the input and output traces coincide.
    ctx.setLineDash(key === 'in' && 'out' in latest ? [6, 3] : []);
    ctx.beginPath();
    let connected = false;
    for (const sample of history) {
      const bytes = sample.buffers.get(id)?.[key];
      if (!Number.isFinite(bytes)) { connected = false; continue; }
      if (connected) ctx.lineTo(x(sample.time), y(bytes));
      else ctx.moveTo(x(sample.time), y(bytes));
      connected = true;
    }
    ctx.stroke(); ctx.setLineDash([]);
    if (Number.isFinite(latest[key])) {
      ctx.beginPath(); ctx.arc(right, y(latest[key]), key === 'out' ? 4 : 3, 0, 2 * Math.PI); ctx.fill();
    }
  }
}

export function renderBufferChart(panel, history, blockedAt) {
  const latest = history.at(-1).buffers;
  let peak = 0;
  for (const sample of history) {
    for (const row of sample.buffers.values()) peak = Math.max(peak, row.in ?? 0, row.out ?? 0);
  }
  const scale = peak > 0 ? 2 ** Math.ceil(Math.log2(peak)) : 1024;
  let index = 0;
  for (const [id, task] of latest) {
    let row = panel.children[index];
    if (!row) {
      row = document.createElement('div');
      row.className = 'buffer-row';
      row.innerHTML = '<div><strong></strong><small></small></div><canvas aria-hidden="true"></canvas><div class="buffer-now"><span class="buffer-in"></span><span class="buffer-out"></span></div>';
      panel.appendChild(row);
    }
    row.querySelector('strong').textContent = task.name;
    row.querySelector('small').textContent = task.name === 'Kafka source' ? 'Flink reader' : '';
    for (const {key, label} of directions) {
      const value = row.querySelector('.buffer-' + key);
      value.hidden = !(key in task);
      value.textContent = value.hidden ? '' : label + ' ' + formatBytes(task[key]);
    }
    drawRow(row.querySelector('canvas'), history, id, scale, blockedAt, index === 0);
    index++;
  }
  while (panel.children.length > index) panel.lastElementChild.remove();
}
