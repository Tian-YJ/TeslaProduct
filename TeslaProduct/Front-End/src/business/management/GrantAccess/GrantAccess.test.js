import assert from 'node:assert/strict';
import { test } from 'node:test';
import { render } from '../../../../test/render.js';
import { GrantAccess } from './index.js';

test('GrantAccess excludes the current administrator from grant targets', () => {
  const queries = [
    [['workspace', '/api/workspace/manage/users'], [
      { id: 'same', name: 'Current administrator' }, { id: 'peer', name: 'Test analyst' },
    ]],
    [['workspace', '/api/workspace/options'], { products: ['G548'], roles: {} }],
  ];
  const markup = render(<GrantAccess session={{ userId: 'same' }}/>, { queries });
  assert.match(markup, /Test analyst/);
  assert.doesNotMatch(markup, /Current administrator/);
  assert.match(markup, /disabled="">Review changes/);
});
