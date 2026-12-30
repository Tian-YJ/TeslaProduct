import assert from 'node:assert/strict';
import { test } from 'node:test';
import { render } from '../../../../test/render.js';
import { Applications } from './index.js';

test('Applications links available and restricted applications to their respective actions', () => {
  const queries = [[['workspace', '/api/workspace/applications'], [
    { product: 'G548', application: 'production', title: 'Production', available: true },
    { product: 'G520', application: 'evidence', title: 'Evidence', available: false },
  ]]];
  const markup = render(<Applications/>, { queries });
  assert.match(markup, /href="\/products\/G548">Open application/);
  assert.match(markup, /href="\/workspace\/request\?product=G520&amp;application=evidence">Request access/);
});
