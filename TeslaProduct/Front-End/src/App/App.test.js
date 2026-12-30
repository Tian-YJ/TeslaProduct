import assert from 'node:assert/strict';
import { test } from 'node:test';
import { render } from '../../test/render.js';
import { App } from './index.js';

test('App shows the enterprise sign-in screen for a signed-out session', () => {
  const queries = [[['session'], { authenticated: false, ssoConfigured: true }]];
  const markup = render(<App/>, { queries });
  assert.match(markup, /href="\/auth\/login"/);
  assert.doesNotMatch(markup, /Workspace navigation/);
});

test('product report routes open the requested period only with access to that product', () => {
  const session = { authenticated: true, products: [], weeklyProducts: ['G520'] };
  const queries = [[['session'], session]];

  assert.match(render(<App/>, { url: '/workspace/products/G520/weekly', queries }), /G520 · Weekly/);
  assert.match(render(<App/>, { url: '/workspace/products/G520/quarterly', queries }), /G520 · Quarterly/);
  assert.match(render(<App/>, { url: '/workspace/products/G548/dashboard', queries }), /You do not have access to this product/);
  assert.match(render(<App/>, { url: '/workspace/products/G520/dashboard', queries }), /This product folder does not exist/);
});
