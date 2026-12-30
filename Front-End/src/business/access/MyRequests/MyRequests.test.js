import assert from 'node:assert/strict';
import { test } from 'node:test';
import { render } from '../../../../test/render.js';
import { MyRequests } from './index.js';

test('MyRequests lists the request history and provides a new-request entry', () => {
  const queries = [[['workspace', '/api/workspace/requests'], []]];
  const markup = render(<MyRequests/>, { queries });
  assert.match(markup, /<h1>My requests<\/h1>/);
  assert.match(markup, /href="\/workspace\/request"/);
});
