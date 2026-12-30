import assert from 'node:assert/strict';
import { test } from 'node:test';
import { render } from '../../../../test/render.js';
import { PageTitle } from './index.js';

test('PageTitle renders the heading, summary, and supplied action', () => {
  const markup = render(<PageTitle title="Products" summary="Authorized products" action={<button>Reload</button>}/>);
  assert.match(markup, /<h1>Products<\/h1>/);
  assert.match(markup, /Authorized products/);
  assert.match(markup, /<button>Reload<\/button>/);
});
