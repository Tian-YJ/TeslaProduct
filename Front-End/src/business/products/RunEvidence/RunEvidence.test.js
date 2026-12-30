import assert from 'node:assert/strict';
import { test } from 'node:test';
import { render } from '../../../../test/render.js';
import { RunEvidence } from './index.js';

test('RunEvidence requires drill-down permission for run details', () => {
  const markup = render(<RunEvidence session={{ products: [{ product: 'G548', permissions: ['view'] }] }}/>,
    { url: '/products/G548/runs/example', route: '/products/:product/runs/:runUid' });
  assert.match(markup, /outside your access scope/);
  assert.doesNotMatch(markup, /Source trace/);
});

test('a failure evidence link opens the selected test and returns to the reporting week', () => {
  const runUid = 'a'.repeat(64);
  const testUid = 'b'.repeat(64);
  const session = { userId: 'analyst', products: [{ product: 'G548', permissions: ['view', 'drill', 'source'] }] };
  const markup = render(<RunEvidence session={session}/>, {
    url: `/products/G548/runs/${runUid}?test=${testUid}&from=failure&week=2026-W51`,
    route: '/products/:product/runs/:runUid',
    queries: [[['evidence', session.userId, 'G548', runUid, 0, testUid], {
      context: { facility: 'FXG' }, run: { script: 'mathslink.js' },
      tests: [{ testUid, sourceIndex: 9, testNumber: 122, name: 'memory check', rc: 233, rcText: 'Failed' }],
      source: { zip: 'example.zip', member: 'test.mle' }, hasMore: false,
    }]],
  });
  assert.match(markup, /href="\/workspace\/products\/G548\/weekly\?week=2026-W51#failure-analysis">Back to failure analysis/);
  assert.match(markup, /<h2>Selected test<\/h2>/);
  assert.match(markup, /<td>9<\/td><td>122<\/td><td>memory check<\/td>/);
  assert.match(markup, /<dd>test\.mle<\/dd>/);
});
