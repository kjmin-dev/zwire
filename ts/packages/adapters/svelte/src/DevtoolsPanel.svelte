<script>
  import { useScope } from '@zwire/svelte';
  import { devtoolsAction } from './devtools.js';

  let { scope, maxEvents, includeValues, editable, class: className = '' } = $props();
  const activeScope = $derived(scope ?? useScope());
</script>

<div
  class={className}
  use:devtoolsAction={{ scope: activeScope, maxEvents, includeValues, editable }}
></div>
