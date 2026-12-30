import assert from 'node:assert/strict';
import { test } from 'node:test';
import { render } from '../../../../test/render.js';
import { Management } from './index.js';

test('Management denies access without platform administration permission', () => {
  const markup = render(<Management session={{ canManage: false }}/>, {
    url: '/workspace/manage/products', route: '/workspace/manage/:page',
  });
  assert.match(markup, /requires platform administration permission/);
  assert.doesNotMatch(markup, /<h1>Product directory/);
});
