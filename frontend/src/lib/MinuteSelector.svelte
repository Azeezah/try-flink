<script>
  let { bounds, value = null, onchange, label = 'Event minute (UTC)' } = $props();
  let selected = $derived(value ?? bounds?.max ?? 0);
  let draft = $state(0);
  $effect(() => { draft = selected; });
  const stamp = ms => ms ? new Date(ms).toISOString().slice(0,16).replace('T',' ') + ' UTC' : 'Waiting for data';
</script>
{#if bounds}<section class="card minute-selector"><strong>{label}</strong><button class="quiet-button" onclick={()=>onchange(null)}>Latest</button><input aria-label={label} type="range" min={bounds.min} max={bounds.max} step="60000" bind:value={draft} onchange={()=>onchange(Number(draft))}/><span>{stamp(selected)}</span></section>{/if}
