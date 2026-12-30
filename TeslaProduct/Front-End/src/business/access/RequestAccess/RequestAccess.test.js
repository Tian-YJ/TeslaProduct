import assert from 'node:assert/strict';
import { test } from 'node:test';
import { render } from '../../../../test/render.js';
import { RequestAccess } from './index.js';

test('RequestAccess preselects the product from the request URL', () => {
  const queries = [[['workspace', '/api/workspace/options'], {
    products: ['G548'], roles: { viewer: ['view'] },
  }]];
  const markup = render(<RequestAccess session={{ displayName: 'Test analyst' }}/>, {
    url: '/workspace/request?product=G548', queries,
  });
  assert.match(markup, /Request product access/);
  assert.match(markup, /checked=""[^>]*\/>G548/);
  assert.match(markup, /Business justification/);
});
