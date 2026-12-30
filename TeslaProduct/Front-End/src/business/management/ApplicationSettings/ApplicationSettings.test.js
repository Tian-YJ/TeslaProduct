import assert from 'node:assert/strict';
import { test } from 'node:test';
import { render } from '../../../../test/render.js';
import { ApplicationSettings } from './index.js';

test('ApplicationSettings renders product selection for configuring applications', () => {
  const markup = render(<ApplicationSettings/>);
  assert.match(markup, /Applications and dashboards/);
  assert.match(markup, /<option[^>]*>G548<\/option>/);
});
