import assert from 'node:assert/strict';
import { test } from 'node:test';
import { render } from '../../../../test/render.js';
import { RemoteState } from './index.js';

test('RemoteState renders the loading, error, and success states', () => {
  assert.match(render(<RemoteState result={{ isPending: true }}>Done</RemoteState>), /Loading…/);
  const failure = render(<RemoteState result={{ isError: true, error: new Error('Unavailable') }}>Done</RemoteState>);
  assert.match(failure, /role="alert">Unavailable/);
  assert.doesNotMatch(failure, /Done/);
  assert.equal(render(<RemoteState result={{}}>Done</RemoteState>), 'Done');
});
