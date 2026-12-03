<script>
  let { plan = {}, vertices = [] } = $props();
  function cleanDescription(description) {
    const html = String(description || '')
      .replace(/<br\s*\/?\s*>/gi, ' · ')
      .replace(/<[^>]*>/g, ' ');
    return new DOMParser().parseFromString(html, 'text/html').body.textContent
      .replace(/\s+/g, ' ').trim();
  }
  let hasDuplicateSinkInputs = $derived.by(() => {
    const sink = (plan.nodes || []).find(node => /Sink:\s*FakeDB/i.test(node.description || node.name || ''));
    if (!sink) return false;
    const inputIds = (sink.inputs || []).map(input => input.id);
    return new Set(inputIds).size < inputIds.length;
  });
  let graph = $derived.by(() => {
    const nodes = plan.nodes || [];
    if (!nodes.length) return { nodes: [], edges: [], width: 0, height: 0 };
    const byId = new Map(nodes.map(node => [node.id, node]));
    const depth = new Map();
    function getDepth(node, visiting = new Set()) {
      if (depth.has(node.id)) return depth.get(node.id);
      if (visiting.has(node.id)) return 0;
      visiting.add(node.id);
      const parents = (node.inputs || []).map(input => byId.get(input.id)).filter(Boolean);
      const level = parents.length ? Math.max(...parents.map(parent => getDepth(parent, visiting))) + 1 : 0;
      visiting.delete(node.id);
      depth.set(node.id, level);
      return level;
    }
    for (const node of nodes) getDepth(node);
    const levels = Math.max(...depth.values()) + 1;
    const columns = Array.from({ length: levels }, () => []);
    for (const node of nodes) columns[depth.get(node.id)].push(node);
    const xGap = 270, yGap = 112, left = 20, top = 22, nodeWidth = 220, nodeHeight = 66;
    const placed = new Map();
    columns.forEach((column, x) => column.forEach((node, y) => placed.set(node.id, {
      ...node,
      x: left + x * xGap,
      y: top + y * yGap,
      width: nodeWidth,
      height: nodeHeight,
      parallelism: vertices.find(vertex => vertex.id === node.id)?.parallelism
        ?? vertices.find(vertex => vertex.name === node.description)?.parallelism,
    })));
    const edges = [];
    for (const target of nodes) {
      const inputs = target.inputs || [];
      const counts = new Map();
      for (const input of inputs) counts.set(input.id, (counts.get(input.id) || 0) + 1);
      const seen = new Map();
      for (const input of inputs) {
        const source = placed.get(input.id), destination = placed.get(target.id);
        if (source && destination) {
          const index = seen.get(input.id) || 0;
          seen.set(input.id, index + 1);
          const offset = (index - (counts.get(input.id) - 1) / 2) * 10;
          edges.push({
            x1: source.x + nodeWidth,
            y1: source.y + nodeHeight / 2 + offset,
            x2: destination.x,
            y2: destination.y + nodeHeight / 2 + offset,
          });
        }
      }
    }
    for (const node of placed.values()) {
      const vertex = vertices.find(item => item.id === node.id);
      node.label = vertex?.name || cleanDescription(node.description || node.name || node.id);
      node.details = cleanDescription(node.description || node.name || node.id);
    }
    return {
      nodes: [...placed.values()], edges,
      width: left * 2 + (levels - 1) * xGap + nodeWidth,
      height: top * 2 + Math.max(...columns.map(column => column.length)) * yGap - (yGap - nodeHeight),
    };
  });
</script>

{#if graph.nodes.length}
  <div class="topology-scroll">
    <svg class="topology-graph" viewBox={`0 0 ${graph.width} ${graph.height}`} role="img" aria-label="Flink job execution plan">
      <defs><marker id="topology-arrow" markerWidth="8" markerHeight="8" refX="7" refY="4" orient="auto"><path d="M0,0 L8,4 L0,8 z" /></marker></defs>
      {#each graph.edges as edge}
        <path class="topology-edge" d={`M ${edge.x1} ${edge.y1} C ${edge.x1 + 24} ${edge.y1}, ${edge.x2 - 24} ${edge.y2}, ${edge.x2} ${edge.y2}`} marker-end="url(#topology-arrow)" />
      {/each}
      {#each graph.nodes as node}
        <g class="topology-node" transform={`translate(${node.x} ${node.y})`}>
          <rect width={node.width} height={node.height} rx="9" />
          <foreignObject x="12" y="7" width={node.width - 24} height={node.height - 14}>
            <div class="topology-node-copy">
              <strong title={node.details}>{node.label}</strong>
              <small>{node.parallelism == null ? 'Execution-plan node' : `Parallelism ${node.parallelism}`}</small>
            </div>
          </foreignObject>
        </g>
      {/each}
    </svg>
  </div>
  {#if hasDuplicateSinkInputs}
    <p class="topology-note">FakeDB receives window results and late-drop events from this task through separate inputs.</p>
  {/if}
{:else}
  <p>Flink has not reported a job plan.</p>
{/if}
