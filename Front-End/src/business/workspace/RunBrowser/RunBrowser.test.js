import assert from 'node:assert/strict';
import { test } from 'node:test';
import { render } from '../../../../test/render.js';
import { RunBrowser } from './index.js';

test('RunBrowser shows a scope message before loading any run data', () => {
  const markup = render(<RunBrowser session={{ products: [] }}/>);
  assert.match(markup, /Drill-down access is required/);
  assert.doesNotMatch(markup, /Published runs/);
});
