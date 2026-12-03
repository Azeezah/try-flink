<script>
  let { title, rows = [], empty = 'No data reported yet.', note = '', columns: requestedColumns = [] } = $props();
  let columns = $derived(requestedColumns.length
    ? requestedColumns
    : [...new Set(rows.flatMap(row => Object.keys(row || {})))].map(key => ({ key, label: heading(key) })));
  function heading(key) { return key.replaceAll('_', ' ').replace(/\b\w/g, letter => letter.toUpperCase()); }
  function display(value, format) {
    if (format) value = format(value);
    if (value == null || value === '') return '—';
    if (typeof value === 'object') return JSON.stringify(value);
    return String(value);
  }
</script>

<section class="data-table card">
  <h3>{title}</h3>
  {#if rows.length}
    <div class="table-wrap"><table>
      <thead><tr>{#each columns as column}<th scope="col">{column.label}</th>{/each}</tr></thead>
      <tbody>
        {#each rows as row, index (`${row.operator ?? row.name ?? ''}:${row.id ?? row.subtask ?? row.partition ?? row.video ?? index}`)}
          <tr>{#each columns as column}<td>{display(row[column.key], column.format)}</td>{/each}</tr>
        {/each}
      </tbody>
    </table></div>
  {:else}
    <p class="empty">{empty}</p>
  {/if}
  {#if note}<p class="chart-note">{note}</p>{/if}
</section>
