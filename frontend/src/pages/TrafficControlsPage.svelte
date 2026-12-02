<script>
  let status = $state({message:'Checking status…',running:false,paused:false,speed:120});
  let error = $state('');
  const speeds = [1,60,120,1000,5000,10000];
  async function post(path, body={}) { const r=await fetch(path,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(body)}); const d=await r.json(); if(!r.ok) throw Error(d.error||d.message); status=d; }
  async function refresh(){try{status=await (await fetch('/api/status')).json();}catch{status.message='Backend unavailable';}}
  refresh(); const timer=setInterval(refresh,2000); $effect(()=>()=>clearInterval(timer));
</script>
<svelte:head><title>Traffic controls · Try Flink</title></svelte:head>
<h1>Traffic controls</h1>
<section class="card controls"><div class="button-row"><button onclick={()=>post(status.running?'/api/traffic':'/api/start',status.running?{paused:!status.paused}:{})}>{status.running&&!status.paused?'Pause':'Start'}</button><button onclick={()=>post('/api/stop')}>Stop</button><button onclick={()=>post('/api/restart')}>Restart</button></div><label>Simulated time speed <select value={status.speed} onchange={e=>post('/api/speed',{speed:Number(e.currentTarget.value)})}>{#each speeds as speed}<option value={speed}>{speed}×</option>{/each}</select></label><p>{status.message}</p>{#if error}<p role="alert">{error}</p>{/if}</section>
