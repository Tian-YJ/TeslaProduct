import assert from 'node:assert/strict';
import { test } from 'node:test';
import { render } from '../../../../test/render.js';
import { State } from './index.js';

test('State styles approved and pending statuses independently', () => {
  assert.match(render(<State value="approved"/>), /class="state good">approved/);
  assert.match(render(<State value="pending"/>), /class="state waiting">pending/);
});
