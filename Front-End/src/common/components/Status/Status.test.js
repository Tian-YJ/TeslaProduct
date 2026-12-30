import assert from 'node:assert/strict';
import { test } from 'node:test';
import { render } from '../../../../test/render.js';
import { Status } from './index.js';

test('Status exposes the appropriate status role', () => {
  assert.match(render(<Status>Loading</Status>), /role="status"/);
  assert.match(render(<Status error>Network error</Status>), /role="alert"/);
});
