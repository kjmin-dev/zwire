<script>
  import { untrack } from 'svelte';
  import { useScope } from '@zwire/svelte';
  import { devtoolsAction } from './devtools.js';

  let { scope, maxEvents, includeValues, editable, class: className = '' } = $props();
  const activeScope = $derived(scope ?? useScope());
  let host;

  // Mounted from an effect: `use:` is deprecated, and `{@attach}` needs a newer Svelte than the
  // supported minimum.
  $effect(() => {
    const options = { scope: activeScope, maxEvents, includeValues, editable };
    const panel = untrack(() => devtoolsAction(host, options));
    return () => panel.destroy();
  });
</script>

<div bind:this={host} class={className}></div>
