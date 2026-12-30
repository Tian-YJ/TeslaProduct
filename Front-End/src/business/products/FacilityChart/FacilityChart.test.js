import assert from 'node:assert/strict';
import { test } from 'node:test';
import { render } from '../../../../test/render.js';
import { FacilityChart } from './index.js';

test('FacilityChart labels the chart container for assistive technology', () => {
  assert.match(render(<FacilityChart rows={[]}/>), /aria-label="Tested devices by facility"/);
});
