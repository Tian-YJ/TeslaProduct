import assert from 'node:assert/strict';
import { test } from 'node:test';
import { render } from '../../../../test/render.js';
import { Notice } from './index.js';

test('Notice announces errors as alerts and ordinary messages as status', () => {
  assert.match(render(<Notice error>Load failed</Notice>), /role="alert">Load failed/);
  assert.match(render(<Notice>Loaded</Notice>), /role="status">Loaded/);
});
