import assert from 'node:assert/strict';
import test from 'node:test';
import { render } from '../../../../../test/render.js';
import { G548Dashboard } from './index.js';

test('renders the G548 dashboard from its scoped snapshot', () => {
  const session = { userId: 'g548-analyst' };
  const date = '2026-11-30';
  const data = {
    startDate: date,
    endDate: '2026-12-06',
    groups: [{ date, facility: 'FXG', runs: 1000 }, { date, facility: 'UNKNOWN', runs: 24 }],
    coveredDates: [date],
    labels: ['Sensor'],
    specialized: [{ category: 'Thermal' }],
  };
  const html = render(<G548Dashboard session={session}/>, {
    queries: [[['workspace', '/api/workspace/weekly/products/G548', session.userId], data]],
  });

  assert.match(html, /G548 · Dashboard/);
  assert.match(html, /1,024/);
  assert.match(html, /Daily run trend/);
  assert.match(html, /FXG/);
  assert.match(html, /Thermal/);
});
