<script>
  import { useHydrate } from './protocol.js';

  let { state, scope, children } = $props();
  $effect(() => {
    useHydrate(state, scope ? { scope } : undefined);
  });
</script>

{@render children?.()}
