import assert from 'node:assert/strict';
import { test } from 'node:test';
import { render } from '../../../../test/render.js';
import { Panel } from './index.js';

test('Panel renders its heading and contents', () => {
  const markup = render(<Panel title="Test evidence"><p>No tests</p></Panel>);
  assert.match(markup, /<h2>Test evidence<\/h2>/);
  assert.match(markup, /<p>No tests<\/p>/);
});
