<script>
  import NavLink from './NavLink.svelte';

  let { page } = $props();
</script>

<aside class="app-sidebar">
  <a class="brand" href="/">TRY FLINK</a>
  <nav aria-label="Main navigation">
    <NavLink href="/" current={page === 'traffic'}>Traffic controls</NavLink>
    <NavLink href="/dashboards" current={page === 'dashboards'}>Dashboards</NavLink>
    <NavLink href="/fault-injection" current={page === 'faults'}>Fault injection</NavLink>
  </nav>
</aside>
