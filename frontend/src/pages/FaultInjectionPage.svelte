<script>
  let delay = $state(0);
  let max = $state(1001);
  let running = $state(null);
  let message = $state('');

  async function api(url, options = {}) {
    const response = await fetch(url, { cache: 'no-store', ...options });
    const result = await response.json();
    if (!response.ok) throw Error(result.error || 'Request failed');
    return result;
  }

  async function load() {
    try {
      const result = await api('/api/faults/db-delay');
      max = result.max_delay_ms + 1;
      delay = result.write_delay_ms ?? max;
    } catch (error) {
      message = error.message;
    }
    try {
      running = (await api('/api/faults/taskmanager')).running;
    } catch {
      running = null;
    }
  }

  async function saveDelay() {
    try {
      const setting = delay === max ? 'infinite' : delay;
      await api(`/api/faults/db-delay?ms=${setting}`, { method: 'PUT' });
      message = setting === 'infinite' ? 'Writes are held until the delay changes.' : `Write delay set to ${delay} ms.`;
    } catch (error) {
      message = error.message;
    }
  }

  async function toggleTaskManager() {
    try {
      const result = await api('/api/faults/taskmanager', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: '{}',
      });
      running = result.running;
      message = running ? 'TaskManager started.' : 'TaskManager stopped.';
    } catch (error) {
      message = error.message;
    }
  }

  load();
</script>

<svelte:head><title>Fault injection · Try Flink</title></svelte:head>
<h1>Fault injection</h1>

<section class="card">
  <div class="row"><h2>FakeDB write delay</h2><strong>{delay === max ? '∞ (indefinite)' : `${delay} ms`}</strong></div>
  <p>Move all the way right to hold writes indefinitely. Move left to resume; the new delay applies to pending writes.</p>
  <input
    type="range"
    min="0"
    {max}
    step="1"
    bind:value={delay}
    aria-label="FakeDB write delay"
    oninput={() => delay = Number(delay)}
    onchange={saveDelay}
  />
  <div class="row muted"><span>0 ms</span><span>∞</span></div>
</section>

<section class="card">
  <h2>Flink worker failure</h2>
  <p>Stop or restart the TaskManager container. If it’s the only worker, the job loses its task slots while it’s stopped.</p>
  <button class="danger" disabled={running === null} onclick={toggleTaskManager}>
    {running === null ? 'Checking TaskManager…' : running ? 'Stop TaskManager' : 'Start TaskManager'}
  </button>
  <p role="status">{message}</p>
</section>
