<script>
  let { href, current, children } = $props();
</script>
<a {href} aria-current={current ? 'page' : undefined}>{@render children()}</a>
