<script>
  let delay=$state(0), max=$state(1001), running=$state(null), message=$state('');
  async function api(url, options={}) { const r=await fetch(url,{cache:'no-store',...options}); const d=await r.json(); if(!r.ok) throw Error(d.error||'Request failed'); return d; }
  async function load(){try{const d=await api('/api/faults/db-delay');max=d.max_delay_ms+1;delay=d.write_delay_ms??max;}catch(e){message=e.message} try{running=(await api('/api/faults/taskmanager')).running}catch{}}
  async function saveDelay(){try{await api('/api/faults/db-delay?ms='+(delay===max?'infinite':delay),{method:'PUT'});message='Delay applied.'}catch(e){message=e.message}}
  async function toggle(){try{const d=await api('/api/faults/taskmanager',{method:'POST',headers:{'Content-Type':'application/json'},body:'{}'});running=d.running;message=running?'TaskManager started.':'TaskManager stopped.'}catch(e){message=e.message}}
  load();
</script>
<svelte:head><title>Fault injection · Try Flink</title></svelte:head><h1>Fault injection</h1>
<section class="card"><div class="row"><h2>FakeDB write delay</h2><strong>{delay===max?'∞ (indefinite)':`${delay} ms`}</strong></div><p>Move all the way right to hold writes indefinitely. Move left to resume.</p><input type="range" min="0" {max} bind:value={delay} oninput={()=>delay=Number(delay)} onchange={saveDelay}/><div class="row muted"><span>0 ms</span><span>∞</span></div></section>
<section class="card"><h2>Flink worker failure</h2><p>Stop or restart the TaskManager container. If it’s the only worker, the job loses its task slots while it’s stopped.</p><button class="danger" onclick={toggle}>{running===null?'Checking…':running?'Stop TaskManager':'Start TaskManager'}</button><p role="status">{message}</p></section>
