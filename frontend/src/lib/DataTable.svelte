<script>
  let { title, rows = [], empty = 'No data reported yet.' } = $props();
  let columns = $derived([...new Set(rows.flatMap(row => Object.keys(row || {})))]);
  function heading(key) {
    return key.replaceAll('_', ' ').replace(/\b\w/g, letter => letter.toUpperCase());
  }
  function display(value) {
    if (value == null || value === '') return '—';
    if (typeof value === 'object') return JSON.stringify(value);
    return String(value);
  }
</script>

<section class="data-table card">
  <h3>{title}</h3>
  {#if rows.length}
    <div class="table-wrap"><table>
      <thead><tr>{#each columns as column}<th scope="col">{heading(column)}</th>{/each}</tr></thead>
      <tbody>
        {#each rows as row, index (`${row.operator ?? row.name ?? ''}:${row.id ?? row.subtask ?? row.partition ?? row.video ?? index}`)}
          <tr>{#each columns as column}<td>{display(row[column])}</td>{/each}</tr>
        {/each}
      </tbody>
    </table></div>
  {:else}
    <p class="empty">{empty}</p>
  {/if}
</section>
