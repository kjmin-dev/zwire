import { NODE_HEIGHT, NODE_WIDTH, layoutGraph } from './layout.ts';
import { panelStyles } from './styles.ts';
import type { DevtoolsEvent, DevtoolsHandle, GraphNode } from './index.ts';

function preview(value: unknown): string {
  // Avoid walking arbitrary application objects, invoking getters or calling toJSON.
  if (value === null) return 'null';
  if (typeof value === 'object') return '[object]';
  if (typeof value === 'function') return '[function]';
  if (typeof value === 'string')
    return JSON.stringify(value.slice(0, 200)) + (value.length > 200 ? '…' : '');
  if (typeof value === 'bigint') return value.toString() + 'n';
  if (typeof value === 'number' || typeof value === 'boolean' || typeof value === 'symbol')
    return value.toString();
  return 'undefined';
}

function describe(event: DevtoolsEvent, includeValues: boolean): string {
  switch (event.type) {
    case 'write':
      return 'prev' in event ? preview(event.prev) + ' → ' + preview(event.next) : 'Value hidden';
    case 'compute':
      return event.durationMs.toFixed(3) + ' ms · ' + (event.changed ? 'changed' : 'unchanged');
    case 'flush':
      return event.effectCount + (event.effectCount === 1 ? ' effect' : ' effects');
    case 'error':
      if (!includeValues) return 'Error hidden';
      try {
        return event.error instanceof Error ? event.error.message : preview(event.error);
      } catch {
        return 'Unreadable error';
      }
  }
  return '';
}

function nameOf(node: GraphNode): string {
  return node.label || node.kind + ' #' + node.id;
}

export interface PanelView {
  schedule(this: void): void;
  refresh(this: void): void;
  dispose(): void;
}

export function createPanel(
  container: HTMLElement,
  recorder: DevtoolsHandle,
  includeValues: boolean,
): PanelView {
  const doc = container.ownerDocument;
  const win = doc.defaultView;
  function el<T extends keyof HTMLElementTagNameMap>(
    tag: T,
    className = '',
    text = '',
  ): HTMLElementTagNameMap[T] {
    const node = doc.createElement(tag);
    if (className) node.className = className;
    if (text) node.textContent = text;
    return node;
  }
  function button(text: string, action: () => void): HTMLButtonElement {
    const btn = el('button', '', text);
    btn.type = 'button';
    btn.addEventListener('click', action);
    return btn;
  }
  const host = el('div', 'zwire-devtools');
  const root = host.attachShadow({ mode: 'open' });
  const panel = el('section');
  panel.setAttribute('aria-label', 'zwire DevTools');
  root.append(el('style', '', panelStyles), panel);

  let paused = false;
  let disposed = false;
  let frame: number | undefined;
  let selected: number | undefined;
  let nodes = new Map<number, GraphNode>();
  let events: readonly DevtoolsEvent[] = [];
  const header = el('header');
  const title = el('div', 'title');
  const status = el('span', 'live', 'Live');
  title.append(el('span', 'logo', '⌁'), el('span', '', 'zwire DevTools'), status);
  const controls = el('div', 'controls');
  const pause = button('Pause', () => {
    paused = !paused;
    pause.textContent = paused ? 'Resume' : 'Pause';
    status.textContent = paused ? 'Paused' : 'Live';
    status.classList.toggle('paused', paused);
    if (!paused) refresh();
  });
  pause.title = 'Freeze the view while recording continues';
  controls.append(pause, button('Refresh', refresh));
  header.append(title, controls);

  const graphBar = el('div', 'bar');
  const graphCount = el('span', 'count');
  graphBar.append(el('span', 'title', 'Dependency graph'), graphCount);
  const workspace = el('div', 'workspace');
  const viewport = el('div', 'viewport');
  viewport.tabIndex = 0;
  viewport.setAttribute('role', 'region');
  viewport.setAttribute('aria-label', 'Dependency graph');
  const inspector = el('aside');
  inspector.setAttribute('aria-label', 'Current node');
  workspace.append(viewport, inspector);

  const bar = el('div', 'bar');
  const timelineTitle = el('div', 'title', 'Timeline');
  const eventCount = el('span', 'count');
  timelineTitle.append(eventCount);
  const filters = el('div', 'controls');
  const kind = el('select');
  kind.setAttribute('aria-label', 'Event type');
  for (const type of ['All events', 'write', 'compute', 'flush', 'error']) {
    const option = el('option', '', type[0]!.toUpperCase() + type.slice(1));
    option.value = type;
    kind.append(option);
  }
  kind.addEventListener('change', renderEvents);
  const byNode = button('Selected only', () => {
    byNode.setAttribute('aria-pressed', String(byNode.getAttribute('aria-pressed') !== 'true'));
    renderEvents();
  });
  byNode.setAttribute('aria-pressed', 'false');
  const clear = button('Clear', () => {
    recorder.clearEvents();
    events = [];
    renderEvents();
  });
  filters.append(kind, byNode, clear);
  bar.append(timelineTitle, filters);
  // Bucket by time rather than event index so a burst occupies one stacked bar.
  const chart = el('div', 'chart');
  const axis = el('div', 'axis');
  const activity = el('div', 'activity');
  const slots = 24;
  let interval: number | undefined;
  const bars = Array.from({ length: slots }, (_, i) => {
    const bin = button('', () => {
      if (!paused) pause.click();
      interval = interval === i ? undefined : i;
      renderEvents();
    });
    bin.className = 'bin';
    activity.append(bin);
    return bin;
  });
  chart.append(activity, axis);
  function timeSlice(): readonly DevtoolsEvent[] {
    chart.hidden = !events.length;
    if (!events.length) return events;
    let start = events[0]!.timestamp;
    let end = start;
    for (const { timestamp } of events) {
      start = Math.min(start, timestamp);
      end = Math.max(end, timestamp);
    }
    const step = Math.ceil((end - start + 1) / slots);
    const origin = end + 1 - slots * step;
    const groups = bars.map((): DevtoolsEvent[] => []);
    let peak = 1;
    for (const event of events) {
      const i = Math.floor((event.timestamp - origin) / step);
      peak = Math.max(peak, groups[i]!.push(event));
    }
    bars.forEach((bin, i) => {
      const group = groups[i]!;
      bin.disabled = !group.length;
      bin.setAttribute('aria-pressed', String(i === interval));
      const from = origin + i * step;
      bin.title = new Date(from).toISOString().slice(11, 23) + ' UTC · ' + group.length + ' events';
      bin.setAttribute('aria-label', 'Inspect ' + bin.title);
      bin.replaceChildren();
      if (!group.length) return;
      const counts = { write: 0, compute: 0, flush: 0, error: 0 };
      for (const event of group) counts[event.type]++;
      for (const [type, count] of Object.entries(counts)) {
        if (!count) continue;
        const segment = el('span', type);
        segment.style.height = (count / peak) * 100 + '%';
        bin.append(segment);
      }
    });
    axis.replaceChildren(
      el('span', '', new Date(origin).toISOString().slice(11, 23)),
      el('span', '', step + ' ms / bar'),
      el('span', '', new Date(end).toISOString().slice(11, 23)),
    );
    return interval === undefined ? events : groups[interval]!;
  }

  const list = el('div', 'list');
  panel.append(header, graphBar, workspace, bar, chart, list);
  container.append(host);

  function inspect(node: GraphNode): void {
    const fields = el('dl');
    function field(label: string, value: string | number): void {
      fields.append(el('dt', '', label), el('dd', '', String(value)));
    }
    field('State', node.state);
    field('Version', node.version);
    if ('value' in node) field('Value', preview(node.value));
    if ('committedValue' in node) field('Committed', preview(node.committedValue));
    if (node.computeCount !== undefined) field('Computes', node.computeCount);
    if (node.lastDurationMs !== undefined)
      field('Last run', node.lastDurationMs.toFixed(3) + ' ms');
    field('Inputs', node.dependencies.map((id) => '#' + id).join(', ') || '—');
    field('Subscribers', node.subscribers.map((id) => '#' + id).join(', ') || '—');
    if (node.kind === 'atom') field('Layers', node.optimisticLayers.join(', ') || '—');
    inspector.replaceChildren(
      el('span', 'tag ' + node.kind, node.kind + ' #' + node.id),
      el('h3', '', nameOf(node)),
      fields,
    );
  }

  function selectNode(id: number, reveal: boolean): void {
    selected = id;
    renderGraph();
    renderEvents();
    if (reveal) {
      viewport
        .querySelector('[aria-pressed="true"]')
        ?.scrollIntoView({ block: 'nearest', inline: 'nearest' });
    }
  }

  const cards = new Map<number, { button: HTMLButtonElement; badge: HTMLElement }>();
  function updateCard(node: GraphNode): void {
    const card = cards.get(node.id)!;
    const badge = node.state === 'clean' ? 'v' + node.version : node.state;
    if (card.badge.textContent !== badge) card.badge.textContent = badge;
    card.button.title = nameOf(node) + ' · ' + node.state;
  }

  function renderGraph(rebuild = true): void {
    graphCount.textContent = nodes.size + (nodes.size === 1 ? ' node' : ' nodes');
    const current = selected === undefined ? undefined : nodes.get(selected);
    byNode.disabled = !current;
    if (rebuild) cards.clear();
    if (!current) {
      viewport.replaceChildren(el('p', 'empty', 'Waiting for reactive nodes'));
      inspector.replaceChildren();
      byNode.setAttribute('aria-pressed', 'false');
      return;
    }
    inspect(current);
    if (!rebuild) {
      for (const node of nodes.values()) updateCard(node);
      return;
    }
    const focused = viewport.contains(root.activeElement)
      ? root.activeElement?.getAttribute('data-id')
      : null;
    const { positions, width, height } = layoutGraph([...nodes.values()]);
    const canvas = el('div', 'canvas');
    canvas.style.width = width + 'px';
    canvas.style.height = height + 'px';
    const ns = 'http://www.w3.org/2000/svg';
    const edges = doc.createElementNS(ns, 'svg');
    edges.setAttribute('width', String(width));
    edges.setAttribute('height', String(height));
    edges.setAttribute('aria-hidden', 'true');
    canvas.append(edges);
    for (const node of nodes.values()) {
      const { x, y } = positions.get(node.id)!;
      for (const dep of node.dependencies) {
        const from = positions.get(dep);
        if (!from) continue;
        const start = from.x + NODE_WIDTH;
        const sy = from.y + NODE_HEIGHT / 2;
        const ey = y + NODE_HEIGHT / 2;
        const bend = Math.max(24, (x - start) / 2);
        const path = doc.createElementNS(ns, 'path');
        path.setAttribute(
          'd',
          `M${start} ${sy} C${start + bend} ${sy} ${x - bend} ${ey} ${x - 2} ${ey} m-6 -4 l6 4 -6 4`,
        );
        if (node.id === selected || dep === selected) path.setAttribute('class', 'active');
        edges.append(path);
      }
      const id = node.id;
      const card = button('', () => selectNode(id, false));
      card.className = 'node ' + node.kind;
      card.dataset.id = String(node.id);
      card.setAttribute('aria-pressed', String(selected === node.id));
      Object.assign(card.style, {
        left: x + 'px',
        top: y + 'px',
        width: NODE_WIDTH + 'px',
        height: NODE_HEIGHT + 'px',
      });
      const meta = el('small');
      const badge = el('span');
      meta.append(el('span', 'tag', node.kind), badge);
      cards.set(id, { button: card, badge });
      updateCard(node);
      card.append(el('b', '', nameOf(node)), meta);
      canvas.append(card);
    }
    viewport.replaceChildren(canvas);
    if (focused)
      canvas
        .querySelector<HTMLButtonElement>(`[data-id="${focused}"]`)
        ?.focus({ preventScroll: true });
  }

  const rows = new WeakMap<DevtoolsEvent, HTMLElement>();
  function renderEvents(): void {
    const slice = timeSlice();
    const only = byNode.getAttribute('aria-pressed') === 'true';
    const visible: HTMLElement[] = [];
    const focused = root.activeElement as HTMLElement | null;
    for (let i = slice.length - 1; i >= 0; i--) {
      const event = slice[i]!;
      if (kind.selectedIndex > 0 && kind.value !== event.type) continue;
      const id = 'nodeId' in event ? event.nodeId : undefined;
      if (only && id !== selected) continue;
      const node = id === undefined ? undefined : nodes.get(id);
      let row = rows.get(event);
      if (!row || (row.tagName === 'BUTTON') !== !!node) {
        row = node && id !== undefined ? button('', () => selectNode(id, true)) : el('div');
        const subject = node
          ? nameOf(node)
          : 'nodeId' in event
            ? event.label || '#' + event.nodeId
            : event.type === 'error'
              ? event.source
              : 'Scope';
        const time = new Date(event.timestamp).toISOString().slice(11, 23);
        const detail = describe(event, includeValues);
        row.title = subject + ' · ' + detail;
        row.append(
          el('span', 'time', time),
          el('span', 'tag', event.type),
          el('span', 'subject', subject),
          el('span', 'detail', detail),
        );
        rows.set(event, row);
      }
      row.className = 'row ' + event.type + (node && id === selected ? ' linked' : '');
      visible.push(row);
    }
    eventCount.textContent = visible.length + ' / ' + events.length + ' · UTC';
    if (!visible.length)
      visible.push(el('p', 'empty', events.length ? 'No matching events' : 'No events recorded'));
    list.replaceChildren(...visible);
    if (focused && list.contains(focused)) focused.focus({ preventScroll: true });
  }

  function refresh(): void {
    if (disposed) return;
    const snapshot = recorder.inspectGraph();
    // Preserve focus, scroll position and pointer targets on frequent value-only changes.
    const rebuild =
      snapshot.length !== nodes.size ||
      snapshot.some((node) => {
        const old = nodes.get(node.id);
        return (
          !old ||
          old.label !== node.label ||
          old.kind !== node.kind ||
          old.dependencies.length !== node.dependencies.length ||
          node.dependencies.some((id, i) => old.dependencies[i] !== id)
        );
      });
    nodes = new Map(snapshot.map((n) => [n.id, n]));
    interval = undefined;
    events = recorder.events();
    if (selected === undefined || !nodes.has(selected)) selected = nodes.keys().next().value;
    renderGraph(rebuild || nodes.size === 0);
    renderEvents();
  }

  refresh();
  return {
    refresh,
    schedule() {
      if (paused || disposed || frame !== undefined || !win) return;
      frame = win.requestAnimationFrame(() => {
        frame = undefined;
        if (!paused) refresh();
      });
    },
    dispose() {
      disposed = true;
      if (frame !== undefined) win?.cancelAnimationFrame(frame);
      cards.clear();
      nodes.clear();
      viewport.replaceChildren();
      inspector.replaceChildren();
      list.replaceChildren();
      events = [];
      host.remove();
      root.replaceChildren();
    },
  };
}
