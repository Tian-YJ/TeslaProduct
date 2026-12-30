import assert from 'node:assert/strict';
import { test } from 'node:test';
import { render } from '../../../../test/render.js';
import { RoleTemplates } from './index.js';

test('RoleTemplates renders the current role and its operation template', () => {
  const queries = [[['workspace', '/api/workspace/manage/roles'], { roles: { viewer: ['view'] } }]];
  const markup = render(<RoleTemplates/>, { queries });
  assert.match(markup, /<td>Product viewer<\/td><td>View dashboard<\/td>/);
  assert.match(markup, /disabled="">Save template/);
});
