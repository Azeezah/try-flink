<script>
  let { onchange } = $props();
  function localTime(value) {
    const local = new Date(value - new Date(value).getTimezoneOffset() * 60_000);
    return local.toISOString().slice(0, 19);
  }

  let selection = $state('live');
  let start = $state(localTime(Date.now() - 15 * 60_000));
  let end = $state(localTime(Date.now()));
  const windows = [
    { value: '60', label: 'Last 1 minute' },
    { value: '900', label: 'Last 15 minutes' },
    { value: '3600', label: 'Last 1 hour' },
    { value: '21600', label: 'Last 6 hours' },
    { value: '86400', label: 'Last 24 hours' },
    { value: '604800', label: 'Last 7 days' },
  ];

  function selectRange(event) {
    selection = event.currentTarget.value;
    if (selection === 'live') onchange({ mode: 'live' });
    else if (selection !== 'custom') onchange({ mode: 'window', seconds: Number(selection) });
  }

  function applyCustom() {
    onchange({ mode: 'custom', start: Date.parse(start), end: Date.parse(end) });
  }
</script>

<section class="time-range-picker" aria-label="Chart time range">
  <label for="chart-range">Chart time range</label>
  <select id="chart-range" value={selection} onchange={selectRange}>
    <option value="live">Live · last 15 minutes</option>
    {#each windows as window}<option value={window.value}>{window.label}</option>{/each}
    <option value="custom">Custom start and end</option>
  </select>
  {#if selection === 'custom'}
    <label>Start <input type="datetime-local" step="1" bind:value={start} /></label>
    <label>End <input type="datetime-local" step="1" bind:value={end} /></label>
    <button onclick={applyCustom}>Load range</button>
  {/if}
</section>
