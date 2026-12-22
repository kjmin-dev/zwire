import assert from 'node:assert/strict';
import { Window } from 'happy-dom';
import {
  atom,
  computed,
  createScope,
  disposeScope,
  subscribe,
} from '../packages/core/src/index.ts';
import { mountDevtools } from '../packages/core/src/devtools/index.ts';
import { createObjectStore } from '../packages/core/src/store/index.ts';
import { createOptimisticLayer } from '../packages/core/src/tx/index.ts';

export async function testDevtoolsPanel(): Promise<void> {
  const win = new Window();
  const container = win.document.body as unknown as HTMLElement;
  const scope = createScope();
  const frame = (): Promise<void> =>
    new Promise((resolve) => {
      win.requestAnimationFrame(() => resolve());
    });
  try {
    const panel = mountDevtools(container, scope, { maxEvents: 6, includeValues: true });
    const shadow = container.firstElementChild!.shadowRoot!;
    const click = (label: string): void => {
      const control = [...shadow.querySelectorAll('button')].find((b) => b.textContent === label);
      assert.ok(control, label);
      control.click();
    };
    assert.match(shadow.querySelector('.viewport')!.textContent, /Waiting/);
    const input = atom(2, { scope, label: '<img src=x>' });
    const doubled = computed(() => input.get() * 2, { scope, label: 'Double' });
    const stop = subscribe(doubled, () => {}, scope);
    input.set(3);
    await frame();
    assert.equal(shadow.querySelectorAll('.node').length, 3);
    assert.equal(shadow.querySelectorAll('path').length, 2);
    assert.equal(shadow.querySelector('img'), null);
    assert.equal(shadow.querySelector('.row.write .detail')?.textContent, '2 → 3');
    shadow.querySelector<HTMLButtonElement>('.row.compute')!.click();
    assert.equal(shadow.querySelector('h3')?.textContent, 'Double');
    click('Selected only');
    assert.ok(shadow.querySelector('.row.compute'));
    assert.equal(shadow.querySelector('.row.write'), null);
    click('Selected only');
    const kind = shadow.querySelector('select')!;
    kind.value = 'write';
    kind.dispatchEvent(new win.Event('change') as unknown as Event);
    assert.equal(shadow.querySelector('.row.compute'), null);
    assert.ok(shadow.querySelector('.row.write'));
    const bin = shadow.querySelector<HTMLButtonElement>('.bin:not(:disabled)')!;
    bin.click();
    assert.equal(bin.getAttribute('aria-pressed'), 'true');
    assert.ok(shadow.querySelector('.paused'));
    bin.click();
    assert.equal(bin.getAttribute('aria-pressed'), 'false');
    const card = shadow.querySelector('.node.computed');
    input.set(4);
    await frame();
    assert.equal(shadow.querySelector('.row.write .detail')?.textContent, '2 → 3');
    for (let n = 5; n <= 10; n++) input.set(n);
    click('Resume');
    assert.ok(card === shadow.querySelector('.node.computed'));
    assert.equal(shadow.querySelector('.row.write .detail')?.textContent, '9 → 10');
    assert.match(shadow.querySelector('.bar .title .count')!.textContent, /\/ 6 /);
    const layer = createOptimisticLayer(scope);
    layer.update(input, (v) => v + 2);
    panel.refresh();
    shadow.querySelector<HTMLButtonElement>('.node.atom')!.click();
    assert.match(shadow.querySelector('aside')!.textContent, /Value12Committed10/);
    layer.revert();
    click('Clear');
    assert.equal(shadow.querySelector('.row'), null);
    panel.dispose();
    panel.dispose();
    assert.equal(container.childElementCount, 0);
    stop();

    const hidden = mountDevtools(container, scope);
    const secret = atom('private', { scope, label: 'Text' });
    secret.set('do not display');
    hidden.refresh();
    const other = container.firstElementChild!.shadowRoot!;
    assert.equal(other.querySelector('.row.write .detail')?.textContent, 'Value hidden');
    assert.doesNotMatch(other.querySelector('section')!.textContent, /private|do not display/);
    assert.equal(other.querySelector('form.editor'), null);
    hidden.dispose();

    // Extended UX: optimisticLayer & storeWrite events, getter-safe object preview,
    // Mermaid/DOT copy, node search & zoom, and opt-in editable primitive atom values.
    {
      const copied: string[] = [];
      Object.defineProperty(win.navigator, 'clipboard', {
        configurable: true,
        value: {
          writeText: async (text: string) => {
            copied.push(text);
          },
        },
      });

      const uxScope = createScope();
      try {
        const uxPanel = mountDevtools(container, uxScope, {
          maxEvents: 32,
          includeValues: true,
          editable: true,
        });
        const uxShadow = container.firstElementChild!.shadowRoot!;
        const uxClick = (label: string): void => {
          const control = [...uxShadow.querySelectorAll('button')].find(
            (b) => b.textContent === label,
          );
          assert.ok(control, label);
          control.click();
        };

        const count = atom(5, { scope: uxScope, label: 'Counter' });
        const store = createObjectStore(uxScope, { name: 'alpha', n: 1 });
        let getterCalls = 0;
        let toJsonCalls = 0;
        const tricky: Record<string, unknown> = { ok: 42, nested: [1, 2] };
        Object.defineProperty(tricky, 'boom', {
          enumerable: true,
          get() {
            getterCalls++;
            throw new Error('getter must not run');
          },
        });
        Object.defineProperty(tricky, 'toJSON', {
          enumerable: false,
          value() {
            toJsonCalls++;
            throw new Error('toJSON must not run');
          },
        });
        const objAtom = atom<Record<string, unknown>>(tricky, { scope: uxScope, label: 'Payload' });

        const opt = createOptimisticLayer(uxScope);
        opt.update(count, (v) => v + 1);
        opt.revert();
        store.setKey('n', 2);
        uxPanel.refresh();

        // optimisticLayer & storeWrite events recorded and rendered
        assert.ok(uxShadow.querySelector('.row.optimisticLayer'));
        assert.ok(uxShadow.querySelector('.row.storeWrite'));

        // Getter-safe object preview & expandable <details>
        const payloadCard = [...uxShadow.querySelectorAll<HTMLButtonElement>('.node')].find((n) =>
          n.textContent?.includes('Payload'),
        )!;
        payloadCard.click();
        assert.equal(getterCalls, 0);
        assert.equal(toJsonCalls, 0);
        assert.match(uxShadow.querySelector('aside')!.textContent, /ok: 42/);
        assert.match(uxShadow.querySelector('aside')!.textContent, /boom: \[getter\]/);
        assert.ok(uxShadow.querySelector('aside details.struct pre'));
        assert.equal(uxShadow.querySelector('aside form.editor'), null);

        // Copy Mermaid & Copy DOT buttons
        uxClick('Copy Mermaid');
        uxClick('Copy DOT');
        await Promise.resolve();
        assert.equal(copied.length, 2);
        assert.match(copied[0]!, /^graph LR/);
        assert.match(copied[1]!, /^digraph zwire \{/);

        // Node search & zoom controls
        const searchInput = uxShadow.querySelector<HTMLInputElement>('input.search')!;
        searchInput.value = 'counter';
        searchInput.dispatchEvent(new win.Event('input') as unknown as Event);
        assert.equal(uxShadow.querySelectorAll('.node:not(.dimmed)').length, 1);
        assert.ok(uxShadow.querySelectorAll('.node.dimmed').length >= 1);
        searchInput.value = '';
        searchInput.dispatchEvent(new win.Event('input') as unknown as Event);
        assert.equal(uxShadow.querySelectorAll('.node.dimmed').length, 0);

        uxClick('+');
        const canvas = uxShadow.querySelector<HTMLElement>('.canvas')!;
        assert.equal(canvas.style.transform, 'scale(1.25)');
        uxClick('125%');
        assert.equal(canvas.style.transform, '');

        // Opt-in primitive atom value editor
        const counterCard = [...uxShadow.querySelectorAll<HTMLButtonElement>('.node')].find((n) =>
          n.textContent?.includes('Counter'),
        )!;
        counterCard.click();
        const form = uxShadow.querySelector<HTMLFormElement>('aside form.editor')!;
        const editInput = form.querySelector<HTMLInputElement>('input')!;
        assert.equal(editInput.value, '5');
        editInput.value = '99';
        form.dispatchEvent(new win.Event('submit', { cancelable: true }) as unknown as Event);
        assert.equal(count.get(), 99);
        assert.ok(objAtom.peek());

        uxPanel.dispose();
      } finally {
        disposeScope(uxScope);
      }
    }

    disposeScope(scope);
    await frame();
    assert.equal(container.childElementCount, 0);
    assert.throws(() => mountDevtools(container, scope), /disposed/);
  } finally {
    disposeScope(scope);
    await win.happyDOM.close();
  }
}
