<script>
  import DataView from '../lib/DataView.svelte';
  let section=$state('application'), data=$state(null), error=$state('');
  const tabs=['application','kafka','flink','windowing','fault-tolerance','correctness'];
  async function refresh(){try{const r=await fetch(`/api/dashboards/${section}`,{cache:'no-store'});data=await r.json();if(!r.ok)throw Error(data.error);error=''}catch(e){error=e.message}}
  $effect(()=>{section;refresh();const timer=setInterval(refresh,1000);return()=>clearInterval(timer)});
</script>
<svelte:head><title>Dashboards · Try Flink</title></svelte:head><h1>Observability dashboards</h1><p>Live metrics from the simulator, Kafka, Flink, and FakeDB.</p>
<nav class="tabs">{#each tabs as tab}<button aria-pressed={section===tab} onclick={()=>section=tab}>{tab.replaceAll('-',' ')}</button>{/each}</nav>
{#if error}<p role="alert">{error}</p>{:else if data}<section class="card"><h2>{section}</h2><DataView value={data}/></section>{:else}<p>Loading metrics…</p>{/if}
