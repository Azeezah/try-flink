<script>
  let { value, depth = 0 } = $props();
  const scalar = item => item === null || ['string','number','boolean'].includes(typeof item);
</script>
{#if scalar(value)}<span>{value ?? '—'}</span>
{:else if Array.isArray(value)}
  {#if value.length}<div class="data-list">{#each value as item, i}<article class="data-item"><strong>{i + 1}</strong><svelte:self value={item} depth={depth + 1}/></article>{/each}</div>{:else}<span>—</span>{/if}
{:else}
  <dl class="data-fields">{#each Object.entries(value) as [key, item]}<div><dt>{key.replaceAll('_',' ')}</dt><dd><svelte:self value={item} depth={depth + 1}/></dd></div>{/each}</dl>
{/if}
