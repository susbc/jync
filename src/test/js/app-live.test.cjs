const assert = require('node:assert/strict');
const { readFileSync } = require('node:fs');
const { join } = require('node:path');
const { test } = require('node:test');
const vm = require('node:vm');

const script = readFileSync(join(__dirname, '../../main/resources/static/js/app-live.js'), 'utf8');

// Exercise the shipped binders with a minimal page and a manually driven interval.
function page(attributes = {}) {
  const listeners = {};
  const card = { getAttribute: key => attributes[key] };
  const gauges = {
    innerHTML: 'old',
    contains: el => el === gauges,
    querySelector: selector => selector === '.gauge.is-pinned' && gauges.pinned,
    getAttribute: () => '/gauges'
  };
  const document = {
    hidden: false,
    querySelectorAll: () => [],
    getElementById: id => ({ 'full-load-card': card, 'resource-gauges': gauges })[id],
    addEventListener: (name, handler) => { listeners[name] = handler; }
  };
  const requests = [];
  const window = { Jync: {}, location: { pathname: '/projects/1' } };
  let tick;
  vm.runInNewContext(script, {
    document, window,
    fetch(url) {
      requests.push(url);
      return Promise.resolve({ ok: true, text: () => Promise.resolve('fragment') });
    },
    DOMParser: class {
      parseFromString() {
        return {
          querySelectorAll: () => [],
          getElementById: id => id === 'resource-gauges' ? { innerHTML: 'new' }
            : document.getElementById(id)
        };
      }
    },
    setInterval(fn) { tick = fn; return 1; },
    clearInterval() { tick = undefined; }
  }, { filename: 'app-live.js' });
  return {
    document, gauges, requests, listeners, bind: window.Jync,
    tick: () => tick(), isPolling: () => Boolean(tick)
  };
}

const flush = () => new Promise(resolve => setImmediate(resolve));

for (const attribute of ['data-project-active', 'data-full-load-active']) {
  test(attribute + ' fetches progress immediately, then pauses on a hidden page', async () => {
    const p = page({ [attribute]: 'true' });
    p.bind.bindFullLoadRefresh();
    assert.deepEqual(p.requests, ['/projects/1/full-load-card']);
    await flush();
    p.tick();
    p.tick(); // A second tick during the same request must not overlap it.
    assert.equal(p.requests.length, 2);
    p.document.hidden = true;
    p.listeners.visibilitychange();
    await flush();
    assert.equal(p.isPolling(), false);
    p.document.hidden = false;
    p.listeners.visibilitychange();
    assert.equal(p.requests.length, 3);
  });
}

test('a stopped project starts polling only after manual sync', () => {
  const p = page({ 'data-refresh-url': '/custom/progress' });
  p.bind.bindFullLoadRefresh();
  assert.equal(p.requests.length, 0);
  assert.equal(p.isPolling(), false);
  p.listeners['jync:full-load-poll']();
  assert.deepEqual(p.requests, ['/custom/progress']);
});

test('gauge focus and pinned overlays guard both the request and DOM replacement', async () => {
  const p = page();
  p.bind.bindResourceRefresh();
  p.document.activeElement = p.gauges;
  p.tick();
  p.document.activeElement = null;
  p.gauges.pinned = true;
  p.tick();
  assert.equal(p.requests.length, 0);
  p.gauges.pinned = false;
  p.tick();
  p.gauges.pinned = true; // Overlay opened while a response was in flight.
  await flush();
  assert.equal(p.gauges.innerHTML, 'old');
  p.gauges.pinned = false;
  p.tick();
  await flush();
  assert.deepEqual(p.requests, ['/gauges', '/gauges']);
  assert.equal(p.gauges.innerHTML, 'new');
});
