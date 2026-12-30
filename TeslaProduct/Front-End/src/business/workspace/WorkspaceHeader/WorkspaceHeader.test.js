import assert from 'node:assert/strict';
import { test } from 'node:test';
import { render } from '../../../../test/render.js';
import { WorkspaceHeader } from './index.js';

test('WorkspaceHeader shows the signed-in user and sign-out action', () => {
  const markup = render(<WorkspaceHeader session={{ authenticated: true, displayName: 'Test analyst' }}/>);
  assert.match(markup, /Test analyst/);
  assert.match(markup, /action="\/auth\/logout"/);
});
