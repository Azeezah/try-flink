<script>
  let { href, current = false, children } = $props();
</script>

<a {href} aria-current={current ? 'page' : undefined}>{@render children()}</a>
