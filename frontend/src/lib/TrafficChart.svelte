<script>
  import { onMount } from 'svelte';

  let { samples = [] } = $props();
  let canvas;

  function draw() {
    if (!canvas) return;
    const ratio = window.devicePixelRatio || 1;
    const width = Math.max(canvas.getBoundingClientRect().width, 320);
    const height = 260;
    canvas.width = Math.round(width * ratio);
    canvas.height = Math.round(height * ratio);
    const ctx = canvas.getContext('2d');
    ctx.setTransform(ratio, 0, 0, ratio, 0, 0);
    ctx.clearRect(0, 0, width, height);

    const visible = samples.slice(-900);
    if (!visible.length) return;
    const left = 42, top = 18, plotW = width - left - 14, plotH = height - top - 28;
    const max = Math.max(1, ...visible.map(sample => Math.max(sample.expected, sample.acked, sample.attempted)));
    ctx.strokeStyle = '#e7ecec';
    ctx.fillStyle = '#7d8588';
    ctx.font = '12px system-ui';
    ctx.textAlign = 'right';
    for (let i = 0; i <= 3; i++) {
      const y = top + plotH * i / 3;
      ctx.beginPath(); ctx.moveTo(left, y); ctx.lineTo(left + plotW, y); ctx.stroke();
      ctx.fillText(Number((max * (3 - i) / 3).toFixed(1)), left - 8, y + 4);
    }
    for (const [key, color] of [['expected', '#7464a2'], ['attempted', '#a96565'], ['acked', '#47719b']]) {
      ctx.strokeStyle = color;
      ctx.lineWidth = 2;
      ctx.beginPath();
      visible.forEach((sample, index) => {
        const x = left + plotW * (visible.length === 1 ? .5 : index / (visible.length - 1));
        const y = top + plotH * (1 - sample[key] / max);
        if (visible.length === 1) { ctx.fillStyle = color; ctx.fillRect(x - 2, y - 2, 4, 4); }
        else if (index === 0) ctx.moveTo(x, y);
        else ctx.lineTo(x, y);
      });
      ctx.stroke();
    }
  }

  $effect(() => { samples; draw(); });
  onMount(() => {
    const observer = new ResizeObserver(draw);
    if (canvas) observer.observe(canvas);
    draw();
    return () => observer.disconnect();
  });
</script>

<canvas bind:this={canvas} class="chart" height="260" aria-label="Kafka traffic rate chart"></canvas>

<style>
  .chart { display:block; width:100%; height:260px; margin-top:12px; border:1px solid #d9dfe0; border-radius:12px; background:#fcfdfd; }
</style>
