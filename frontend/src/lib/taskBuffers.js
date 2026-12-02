function totalBytes(vertex, field) {
  const subtasks = vertex.subtasks || [];
  const values = subtasks.map(task => task[field]);
  return subtasks.length && subtasks.length === vertex.parallelism
    && values.every(value => Number.isFinite(value) && value >= 0)
    ? values.reduce((sum, value) => sum + value, 0)
    : null;
}

function totalBuffers(vertex, field) {
  const subtasks = vertex.subtasks || [];
  const values = subtasks.map(task => task[field]);
  return subtasks.length && subtasks.length === vertex.parallelism
    && values.every(value => Number.isFinite(value) && value >= 0)
    ? values.reduce((sum, value) => sum + value, 0)
    : null;
}

export function taskBuffers(flink) {
  const vertices = flink?.vertices || [];
  const consumers = new Map(vertices.map(vertex => [vertex.id, new Set()]));
  const outputs = new Map(vertices.map(vertex => [vertex.id, {
    bytes: totalBytes(vertex, 'output_queue_bytes'),
    buffers: totalBuffers(vertex, 'output_queue_buffers'),
  }]));
  for (const vertex of vertices) {
    for (const id of new Set(vertex.inputs || [])) consumers.get(id)?.add(vertex.id);
  }

  return vertices.map(vertex => {
    const inputs = [...new Set(vertex.inputs || [])];
    let name = (vertex.name || 'Task').split(' -> ')[0];
    if (name.startsWith('Source: youtube_inbound_stream')) name = 'Kafka source';
    if (name === 'Clicks per video per minute') name = 'Window aggregation';
    if (name === 'Sink: FakeDB') name = 'FakeDB sink';
    const row = { id: vertex.id, name };
    if (inputs.length) {
      if (flink?.cluster?.taskmanagers === 1 && inputs.every(id => consumers.get(id)?.size === 1)) {
        const upstream = inputs.map(id => outputs.get(id));
        row.in = upstream.every(value => Number.isFinite(value?.bytes))
          ? upstream.reduce((sum, value) => sum + value.bytes, 0) : null;
        row.inBuffers = upstream.every(value => Number.isFinite(value?.buffers))
          ? upstream.reduce((sum, value) => sum + value.buffers, 0) : null;
      } else {
        row.in = totalBytes(vertex, 'input_queue_bytes');
        row.inBuffers = totalBuffers(vertex, 'input_queue_buffers');
      }
    }
    if (consumers.get(vertex.id)?.size) {
      row.out = outputs.get(vertex.id)?.bytes ?? null;
      row.outBuffers = outputs.get(vertex.id)?.buffers ?? null;
    }
    return row;
  });
}
