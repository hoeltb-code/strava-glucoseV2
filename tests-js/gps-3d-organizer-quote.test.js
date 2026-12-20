import test from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import vm from 'node:vm';

const source = fs.readFileSync(new URL('../static/js/gps-3d-organizer-quote.js', import.meta.url), 'utf8');

function harness({fetchResult, containerPresent = true} = {}) {
  let submit, callbacks, resets = [], requests = [], formResets = 0, renders = 0;
  const button = {disabled: false};
  const status = {hidden: true, textContent: '', classList: {add() {}, remove() {}}};
  const container = {dataset: {sitekey: 'public-site-key'}};
  const form = {action: '/ui/gps-3d-studio-organizer/quote',
    querySelector: () => button,
    addEventListener: (_, fn) => { submit = fn; },
    reset: () => { formResets++; }};
  const window = {turnstile: {
    render: (target, options) => { assert.equal(target, container); callbacks = options; renders++; return 0; },
    reset: id => resets.push(id),
  }};
  const context = {window, Error,
    document: {getElementById: id => ({'organizer-quote-form': form, 'organizer-quote-status': status,
      'organizer-quote-turnstile': containerPresent ? container : null})[id]},
    FormData: class extends Map {constructor() {super();}},
    fetch: async (...args) => {
      requests.push(args);
      return fetchResult ? await fetchResult(...args) : {ok: true, json: async () => ({sent: true})};
    },
  };
  vm.runInNewContext(source, context);
  return {button, status, window, callbacks, resets, requests,
    submit: () => submit({preventDefault() {}}),
    formResets: () => formResets, renders: () => renders};
}

test('requires a completed challenge, renders once, and rejects expiry', async () => {
  const h = harness();
  assert.equal(h.button.disabled, true);
  assert.equal(h.callbacks.action, 'organizer_quote');
  h.window.onOrganizerQuoteTurnstileLoad();
  assert.equal(h.renders(), 1);
  await h.submit();
  assert.equal(h.requests.length, 0);
  h.callbacks.callback('fresh-token');
  assert.equal(h.button.disabled, false);
  assert.equal(h.status.hidden, true);
  h.callbacks['expired-callback']();
  assert.equal(h.button.disabled, true);
  await h.submit();
  assert.equal(h.requests.length, 0);
});

test('success consumes the token and resets only this widget, including widget ID zero', async () => {
  const h = harness();
  h.callbacks.callback('fresh-token');
  await h.submit();
  assert.equal(h.requests[0][0], '/ui/gps-3d-studio-organizer/quote');
  assert.equal(h.requests[0][1].body.get('cf-turnstile-response'), 'fresh-token');
  assert.equal(h.requests[0][1].credentials, 'same-origin');
  assert.equal(h.formResets(), 1);
  assert.deepEqual(h.resets, [0]);
  assert.equal(h.button.disabled, true);
  await h.submit();
  assert.equal(h.requests.length, 1);
  h.callbacks.callback('next-token');
  assert.equal(h.button.disabled, false);
});

test('server and network failures preserve input and require a new token', async () => {
  for (const fetchResult of [
    async () => ({ok: false, json: async () => ({detail: 'Refusé'})}),
    async () => { throw new Error('Offline'); },
    async () => ({ok: false, json: async () => { throw new Error('Invalid JSON'); }}),
  ]) {
    const h = harness({fetchResult});
    h.callbacks.callback('fresh-token');
    await h.submit();
    assert.equal(h.formResets(), 0);
    assert.deepEqual(h.resets, [0]);
    assert.equal(h.button.disabled, true);
    await h.submit();
    assert.equal(h.requests.length, 1);
  }
});

test('blocks duplicate submissions while the request is running', async () => {
  let complete;
  const h = harness({fetchResult: () => new Promise(resolve => { complete = resolve; })});
  h.callbacks.callback('fresh-token');
  const pending = h.submit();
  await h.submit();
  assert.equal(h.requests.length, 1);
  assert.equal(h.button.disabled, true);
  complete({ok: true, json: async () => ({sent: true})});
  await pending;
  assert.deepEqual(h.resets, [0]);
});

test('missing configuration and widget errors keep sending disabled', async () => {
  const missing = harness({containerPresent: false});
  assert.equal(missing.renders(), 0);
  await missing.submit();
  assert.equal(missing.requests.length, 0);
  const h = harness();
  h.callbacks.callback('fresh-token');
  h.callbacks['error-callback']();
  assert.equal(h.button.disabled, true);
  await h.submit();
  assert.equal(h.requests.length, 0);
});
