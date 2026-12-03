<script>
  let { label, value, detail = '' } = $props();
</script>
<article class="card metric-card"><span class="kpi-label">{label}</span><strong class="kpi-value">{value ?? '—'}</strong>{#if detail}<span class="kpi-foot">{detail}</span>{/if}</article>
