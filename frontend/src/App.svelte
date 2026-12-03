<script>
  import Sidebar from './lib/Sidebar.svelte';
  import TrafficControlsPage from './pages/TrafficControlsPage.svelte';
  import DashboardsPage from './pages/DashboardsPage.svelte';
  import FaultInjectionPage from './pages/FaultInjectionPage.svelte';

  const path = window.location.pathname;
  const page = path === '/dashboards'
    ? 'dashboards'
    : path === '/fault-injection'
      ? 'faults'
      : 'traffic';
</script>

<div class="app-layout" class:traffic={page === 'traffic'}>
  <Sidebar {page} />
  <div class="app-content">
    {#if page === 'traffic'}
      <TrafficControlsPage />
    {:else if page === 'faults'}
      <FaultInjectionPage />
    {:else}
      <DashboardsPage />
    {/if}
  </div>
</div>
