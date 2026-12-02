<script>
  let { label, value, detail = '' } = $props();
</script>
<article class="metric-card"><span>{label}</span><strong>{value ?? '—'}</strong>{#if detail}<small>{detail}</small>{/if}</article>
