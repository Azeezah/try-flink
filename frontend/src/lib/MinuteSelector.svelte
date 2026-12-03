<script>
  let { bounds, value = null, onchange, label = 'Event minute (UTC)' } = $props();
  let selected = $derived(value ?? bounds?.max ?? 0);
  let draft = $state(0);
  let editorOpen = $state(false);
  let editor = $state('');
  $effect(() => { draft = selected; });
  const stamp = ms => ms ? new Date(ms).toISOString().slice(0, 16).replace('T', ' ') + ' UTC' : 'Waiting for data';

  function edit() {
    if (!bounds) return;
    editor = new Date(selected).toISOString().slice(0, 16).replace('T', ' ');
    editorOpen = true;
  }
  function commit() {
    const match = editor.trim().match(/^(\d{4})-(\d{2})-(\d{2})[ T](\d{2}):(\d{2})$/);
    if (!match) return;
    const [, y, m, d, h, min] = match.map((part, i) => i ? Number(part) : part);
    const candidate = Date.UTC(y, m - 1, d, h, min);
    const date = new Date(candidate);
    if (date.getUTCFullYear() !== y || date.getUTCMonth() !== m - 1 || date.getUTCDate() !== d || date.getUTCHours() !== h || date.getUTCMinutes() !== min || candidate < bounds.min || candidate > bounds.max) return;
    editorOpen = false;
    onchange(candidate);
  }
</script>

{#if bounds}
  <section class="card minute-picker">
    <label for="event-minute">{label}</label>
    <input id="event-minute" type="range" min={bounds.min} max={bounds.max} step="60000" value={draft} aria-label={label} oninput={event => draft = Number(event.currentTarget.value)} onchange={() => onchange(Number(draft))}>
    <button class="quiet-button" type="button" onclick={() => { editorOpen = false; onchange(null); }}>Latest</button>
    <button class="minute-value" type="button" aria-label="Edit selected event minute" onclick={edit} hidden={editorOpen}>{stamp(selected)}</button>
    <input class="minute-editor" type="text" inputmode="numeric" placeholder="YYYY-MM-DD HH:mm" aria-label="Edit event minute in UTC" bind:value={editor} hidden={!editorOpen} onkeydown={event => event.key === 'Enter' && commit()} onblur={commit}>
  </section>
{/if}
