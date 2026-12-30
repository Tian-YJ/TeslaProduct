import assert from 'node:assert/strict';
import { test } from 'node:test';
import { render } from '../../../../test/render.js';
import { Pagination } from './index.js';

test('Pagination disables unavailable navigation and calculates the page number', () => {
  const markup = render(<Pagination offset={0} hasMore={false} onPage={() => {}}/>);
  assert.match(markup, /disabled="">Previous/);
  assert.match(markup, /disabled="">Next/);
  assert.match(render(<Pagination offset={50} hasMore onPage={() => {}}/>), /Page 2/);
  assert.match(render(<Pagination offset={5} pageSize={5} hasMore onPage={() => {}}/>), /Page 2/);
});
