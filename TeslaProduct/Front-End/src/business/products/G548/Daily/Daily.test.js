import assert from 'node:assert/strict';
import test from 'node:test';
import { render } from '../../../../../test/render.js';
import { G548Daily } from './index.js';

test('G548 Daily reserves yield values and renders facility data only for populated metrics', () => {
  const session = { userId: 'analyst' };
  const data = {
    date: '2026-12-06', mode: 'snapshot', timeZone: 'Asia/Shanghai',
    queriedAt: '2026-12-07T02:00:00Z',
    rows: [{ metric: 'thermal', facility: 'FXG', samples: 16, values: [39, 45, 47, 50, 52] }],
  };
  const markup = render(<G548Daily session={session}/>, {
    queries: [[['g548-daily-test-distributions', session.userId, ''], data]],
  });

  assert.match(markup, /FPY<\/th><th scope="col">APY<\/th><th scope="col">LPY<\/th>/);
  assert.match(markup, /<td><\/td><td><\/td><td><\/td>/);
  assert.match(markup, /GPU average final temperature \(°C\) box plot by facility/);
  assert.match(markup, /No NVLink measurements for this date/);
  assert.equal((markup.match(/>Missing<\/span>/g) || []).length, 1);
  assert.doesNotMatch(markup, /Missing data/);
  assert.match(markup, /Databricks snapshot/);
  assert.match(markup, /aria-label="Copy Thermal box plot image"/);
  assert.doesNotMatch(markup, /aria-label="Copy NVLink box plot image"/);
});

test('G548 Daily marks confirmed no measurements separately from source unavailability', () => {
  const session = { userId: 'analyst' };
  const date = { date: '2026-12-07', timeZone: 'Asia/Shanghai', rows: [] };
  const report = data => render(<G548Daily session={session}/>, {
    queries: [[['g548-daily-test-distributions', session.userId, ''], { ...date, ...data }]],
  });

  const missing = report({ mode: 'live', queriedAt: '2026-12-07T07:00:00Z' });
  assert.match(missing, />Missing data<\/span>/);
  assert.equal((missing.match(/>Missing<\/span>/g) || []).length, 2);
  assert.doesNotMatch(missing, /box plot by facility/);

  const unavailable = report({ mode: 'unavailable' });
  assert.doesNotMatch(unavailable, />Missing(?: data)?<\/span>/);
  assert.match(unavailable, /Test measurements are unavailable/);

  const stale = report({ mode: 'live', cacheStatus: 'stale', queriedAt: '2026-12-07T06:00:00Z' });
  assert.doesNotMatch(stale, />Missing(?: data)?<\/span>/);
  assert.match(stale, /The latest measurements could not be verified/);
});

test('G548 Daily shows reported lane BER with no distribution snapshot', () => {
  const session = { userId: 'analyst' };
  const data = {
    date: '2026-12-08', mode: 'unavailable', timeZone: 'Asia/Shanghai', rows: [],
    nvlinkFailureLog: {
      mode: 'snapshot', queriedAt: '2026-12-08T03:00:00Z',
      rows: [{ facility: 'FXHC', testAt: '2026-12-08T02:30:00Z', errorCode: '0001', lane: 0,
        ber: 5.0123e-7, threshold: 5e-7, matchedLogs: 24, values: [5.001e-7, 5.011e-7, 5.013e-7, 5.02e-7, 5.03e-7] }],
    },
  };
  const markup = render(<G548Daily session={session}/>, {
    queries: [[['g548-daily-test-distributions', session.userId, ''], data]],
  });

  assert.match(markup, /Measured lane BER in NVLink failure logs/);
  assert.match(markup, /Lane BER in NVLink threshold breach logs box plot by facility/);
  assert.match(markup, /5\.013000e-7/);
  assert.match(markup, /<td>FXHC<\/td><td>24<\/td>/);
  assert.match(markup, /<td>0<\/td><td>5\.0123e-7<\/td><td>5e-7<\/td><td>0001<\/td>/);
  assert.doesNotMatch(markup, /Copy NVLink box plot image/);
});
