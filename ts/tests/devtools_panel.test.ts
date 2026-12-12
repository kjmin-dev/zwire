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
    disposeScope(scope);
    await frame();
    assert.equal(container.childElementCount, 0);
    assert.throws(() => mountDevtools(container, scope), /disposed/);
  } finally {
    disposeScope(scope);
    await win.happyDOM.close();
  }
}
