import assert from 'node:assert/strict';
import { test } from 'node:test';
import { render } from '../../../../test/render.js';
import { DataTable } from './index.js';

test('DataTable renders a header and data row or an empty message', () => {
  const markup = render(<DataTable headers={['Factory']} rows={[[<strong>FXG</strong>]]}/>);
  assert.match(markup, /scope="col">Factory</);
  assert.match(markup, /<strong>FXG<\/strong>/);
  assert.match(render(<DataTable headers={['Factory']} rows={[]}/>), /No matching records/);
  const emptyWithFilters = render(<DataTable headers={[<button>Clear filter</button>]} rows={[]} keepHeaders/>);
  assert.match(emptyWithFilters, /<thead>.*<button>Clear filter<\/button>.*<\/thead>/);
  assert.match(emptyWithFilters, /No matching records/);
});
