import assert from 'node:assert/strict';
import { test } from 'node:test';
import { render } from '../../../../test/render.js';
import { ProductDirectory } from './index.js';

test('ProductDirectory shows the SKU and facility counts from the product directory', () => {
  const queries = [[['workspace', '/api/workspace/manage/products'], [
    { product: 'G548', facilities: ['FXG'], skuCount: 2, pilot: true },
  ]]];
  const markup = render(<ProductDirectory/>, { queries });
  assert.match(markup, /Observed SKUs/);
  assert.match(markup, /<td>G548<\/td><td>2<\/td><td>FXG<\/td>/);
});
