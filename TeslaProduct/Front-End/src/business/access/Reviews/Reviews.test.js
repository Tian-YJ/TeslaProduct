import assert from 'node:assert/strict';
import { test } from 'node:test';
import { render } from '../../../../test/render.js';
import { Reviews } from './index.js';

test('Reviews requires an assigned product review scope', () => {
  const markup = render(<Reviews session={{ reviewProducts: [] }}/>);
  assert.match(markup, /No product review scope is assigned/);
  assert.doesNotMatch(markup, /Assigned review items/);
});
