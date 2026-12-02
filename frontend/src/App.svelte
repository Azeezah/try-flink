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

<div class="layout">
  <Sidebar {page} />
  <main class="content">
    {#if page === 'traffic'}
      <TrafficControlsPage />
    {:else if page === 'faults'}
      <FaultInjectionPage />
    {:else}
      <DashboardsPage />
    {/if}
  </main>
</div>
