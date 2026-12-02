<script>
  let delay = $state(0);
  let max = $state(1001);
  let running = $state(null);
  let delayStatus = $state('Reading current delay…');
  let killStatus = $state('');
  let delayBusy = $state(true);
  let taskManagerBusy = $state(false);
  let retryVisible = $state(false);

  async function api(url, options = {}) {
    const response = await fetch(url, { cache: 'no-store', ...options });
    const result = await response.json();
    if (!response.ok) throw Error(result.error || 'Request failed.');
    return result;
  }

  async function loadDelay(save = false) {
    delayBusy = true;
    retryVisible = false;
    delayStatus = save ? 'Applying delay…' : 'Reading current delay…';
    try {
      const result = save
        ? await api(`/api/faults/db-delay?ms=${delay === max ? 'infinite' : delay}`, { method: 'PUT' })
        : await api('/api/faults/db-delay');
      max = result.max_delay_ms + 1;
      delay = result.write_delay_ms ?? max;
      delayStatus = save ? 'Delay applied.' : '';
    } catch (problem) {
      delayStatus = problem.message || 'Could not read or update the delay.';
      retryVisible = true;
    } finally {
      delayBusy = false;
    }
  }

  async function refreshTaskManager() {
    try {
      const result = await api('/api/faults/taskmanager');
      running = result.running;
      killStatus = running ? 'TaskManager is running.' : 'TaskManager is stopped.';
    } catch (problem) {
      running = null;
      killStatus = problem.message || 'TaskManager status unavailable.';
    }
  }

  async function toggleTaskManager() {
    taskManagerBusy = true;
    killStatus = running ? 'Stopping TaskManager…' : 'Starting TaskManager…';
    try {
      const result = await api('/api/faults/taskmanager', {
        method: 'POST', headers: { 'Content-Type': 'application/json' }, body: '{}',
      });
      running = result.running;
      killStatus = running ? 'TaskManager started.' : 'TaskManager stopped.';
    } catch (problem) {
      killStatus = problem.message || 'TaskManager request failed.';
    } finally {
      taskManagerBusy = false;
    }
  }

  loadDelay();
  refreshTaskManager();
</script>

<svelte:head><title>Fault injection · Try Flink</title></svelte:head>
<main class="fault-page">
  <h1>Fault injection</h1>
  <section>
    <div class="row">
      <h2><label for="delay">FakeDB write delay</label></h2>
      <output for="delay">{delay === max ? '∞ (indefinite)' : `${Number(delay).toLocaleString()} ms`}</output>
    </div>
    <p id="delay-help">Move all the way right to hold writes indefinitely. Move left to resume, or set 0 ms for full speed.</p>
    <input type="range" id="delay" min="0" max={max} step="1" value={delay} aria-describedby="delay-help" aria-valuetext={delay === max ? 'Infinite delay' : `${delay} milliseconds`} disabled={delayBusy} oninput={event => delay = Number(event.currentTarget.value)} onchange={() => loadDelay(true)}>
    <div class="row limits"><span>0 ms</span><span>∞</span></div>
    <p class="delay-status" role="status">{delayStatus}</p>
    {#if retryVisible}<button type="button" class="retry" onclick={() => loadDelay()}>Read current delay</button>{/if}
  </section>

  <section>
    <h2>Flink worker failure</h2>
    <p>Stop or restart the TaskManager container. If it’s the only worker, the job loses all its task slots while it’s stopped.</p>
    <button type="button" class="danger" disabled={running === null || taskManagerBusy} onclick={toggleTaskManager}>
      {running === null ? 'Checking TaskManager…' : running ? 'Stop TaskManager' : 'Start TaskManager'}
    </button>
    <p class="kill-status" role="status">{killStatus}</p>
  </section>
</main>

<style>
  .fault-page { width:min(720px,100%); margin:0 auto; padding:36px 20px; color:#20272b; font:15px/1.5 system-ui,sans-serif; }
  h1 { font-size:30px; letter-spacing:-.025em; margin:26px 0 18px; }
  h2 { font-size:19px; margin:0; }
  p { color:#606e75; margin:6px 0 16px; }
  section { margin:12px 0; padding:22px; border:1px solid #dce3e5; border-radius:11px; background:#fff; }
  .row { display:flex; align-items:baseline; justify-content:space-between; gap:12px; }
  output { color:#476f99; font-weight:650; font-variant-numeric:tabular-nums; }
  input[type="range"] { width:100%; margin:0; accent-color:#476f99; cursor:pointer; }
  .limits { color:#606e75; font-size:13px; }
  button { padding:8px 14px; border:1px solid #dce3e5; border-radius:8px; background:#fff; color:#20272b; font:inherit; cursor:pointer; }
  .danger { border-color:#dbb5b5; background:#fbeaea; color:#8b3737; font-weight:600; }
  button:disabled,input:disabled { opacity:.5; cursor:default; }
  .delay-status:empty,.kill-status:empty { display:none; }
  [role="status"] { margin:12px 0 0; }
  .retry { margin-top:8px; }
</style>
