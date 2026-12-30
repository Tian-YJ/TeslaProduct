import assert from 'node:assert/strict';
import { test } from 'node:test';
import { render } from '../../../../test/render.js';
import { ProductCatalog } from './index.js';

test('ProductCatalog offers an access request when the viewer has no products', () => {
  const markup = render(<ProductCatalog session={{ products: [] }}/>);
  assert.match(markup, /Product access pending/);
  assert.match(markup, /href="\/workspace\/request">Request product access/);
});

test('the G548 card opens its product folder when the account has report access', () => {
  const products = [{ product: 'G548', permissions: ['view'] }];
  const markup = render(<ProductCatalog session={{ products, weeklyProducts: ['G520', 'G548'] }}/>);
  assert.match(markup, /<h2>.*>G548<\/a><\/h2>.*<h2>.*>G520<\/a><\/h2>/);
  assert.match(markup, /href="\/workspace\/products\/G548">Open product folder/);
  assert.doesNotMatch(markup, /href="\/products\/G548">Open dashboard/);

  const liveOnly = render(<ProductCatalog session={{ products }}/>);
  assert.match(liveOnly, /href="\/products\/G548">Open dashboard/);
});

test('ProductCatalog filters visible products by code and expects one match before opening', () => {
  const session = { products: [], weeklyProducts: ['G520', 'G548'] };
  const show = value => render(<ProductCatalog session={session}/>, {
    url: '/products?' + new URLSearchParams({ q: value }),
  });

  const match = show('g548');
  assert.match(match, /aria-label="Search products"/);
  assert.match(match, /href="\/workspace\/products\/G548">G548/);
  assert.doesNotMatch(match, /href="\/workspace\/products\/G520"/);
  assert.match(match, /<button type="submit">Open<\/button>/);

  const ambiguous = show('G5');
  assert.match(ambiguous, /<button type="submit" disabled="">Open<\/button>/);

  const noMatch = show('G999');
  assert.match(noMatch, /No matching products/);
  assert.doesNotMatch(noMatch, /href="\/workspace\/products\//);
});
