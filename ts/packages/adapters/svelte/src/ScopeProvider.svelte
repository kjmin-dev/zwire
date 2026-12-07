<script>
  import { provideScope } from '@zwire/svelte';

  let { scope, mode, children } = $props();
  const initialMode = (() => mode)();
  provideScope(() => scope, { mode: initialMode });
</script>

{#key scope}
  {@render children?.()}
{/key}
