import assert from 'node:assert/strict';
import { test } from 'node:test';
import { render } from '../../../../test/render.js';
import { ActionState } from './index.js';

test('ActionState renders a save confirmation and hides an idle action', () => {
  assert.match(render(<ActionState action={{ isSuccess: true }}/>), /Changes saved/);
  assert.equal(render(<ActionState action={{}}/>), '');
});
