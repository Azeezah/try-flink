function total(vertex, field) {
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
    bytes: total(vertex, 'output_queue_bytes'),
    buffers: total(vertex, 'output_queue_buffers'),
  }]));
  for (const vertex of vertices) {
    for (const id of new Set(vertex.inputs || [])) consumers.get(id)?.add(vertex.id);
  }

  return vertices.map(vertex => {
    const inputs = [...new Set(vertex.inputs || [])];
    const row = { id: vertex.id, name: vertex.name || 'Task' };
    if (inputs.length) {
      row.in = total(vertex, 'input_queue_bytes');
      row.inBuffers = total(vertex, 'input_queue_buffers');
    }
    if (consumers.get(vertex.id)?.size) {
      row.out = outputs.get(vertex.id)?.bytes ?? null;
      row.outBuffers = outputs.get(vertex.id)?.buffers ?? null;
    }
    return row;
  });
}
