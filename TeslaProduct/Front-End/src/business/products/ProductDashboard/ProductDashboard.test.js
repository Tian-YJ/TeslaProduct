import assert from 'node:assert/strict';
import { test } from 'node:test';
import { render } from '../../../../test/render.js';
import { ProductDashboard } from './index.js';

test('ProductDashboard shows the G548 controls and enforces product scope', () => {
  const location = { url: '/products/G548', route: '/products/:product' };
  const grant = { product: 'G548', factoryZones: {}, enterpriseZone: 'Asia/Shanghai', permissions: ['view'] };
  const markup = render(<ProductDashboard session={{ products: [grant], weeklyProducts: ['G548'] }}/>, location);
  assert.match(markup, /G548 production dashboard/);
  assert.match(markup, /Business date/);
  assert.match(markup, /href="\/workspace\/products\/G548">G548/);
  assert.doesNotMatch(markup, /Domain sign-in|Server IP sign-in|Daily comparison across facilities/);
  assert.match(render(<ProductDashboard session={{ products: [] }}/>, location), /outside your access scope/);
});
