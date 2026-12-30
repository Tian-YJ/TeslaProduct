import assert from 'node:assert/strict';
import { test } from 'node:test';
import { render } from '../../../../test/render.js';
import { OperationPicker } from './index.js';

test('OperationPicker keeps dashboard view mandatory and reflects the selected operations', () => {
  const markup = render(<OperationPicker value={['view', 'drill']} change={() => {}}/>);
  assert.match(markup, /<input[^>]+disabled=""[^>]+checked=""[^>]*\/>View dashboard/);
  assert.match(markup, /<input[^>]+checked=""[^>]*\/>Drill down/);
  assert.match(markup, /<input type="checkbox"\/>View source reference/);
});
