import assert from 'node:assert/strict';
import { test } from 'node:test';
import { render } from '../../../../test/render.js';
import { Users } from './index.js';

test('Users shows the registered user and their authorized product', () => {
  const queries = [[['workspace', '/api/workspace/manage/users?search='], [{
    id: 'user-a', name: 'Test analyst', products: [{ product: 'G548', permissions: ['view'] }],
    reviewProducts: [], managedGrants: [], role: 'Analyst',
  }]]];
  const markup = render(<Users session={{ userId: 'admin-a' }}/>, { queries });
  assert.match(markup, /Registered users/);
  assert.match(markup, /<td>Test analyst<\/td><td>Analyst<\/td><td>G548<\/td>/);
});
