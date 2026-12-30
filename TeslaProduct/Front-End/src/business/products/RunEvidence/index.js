import { useQuery } from '@tanstack/react-query';
import { Link, useParams, useSearchParams } from 'react-router-dom';
import { Pagination } from '../../../common/components/Pagination/index.js';
import { Status } from '../../../common/components/Status/index.js';
import { api } from '../../../common/lib/api.js';
import { amount, rc } from '../../../common/lib/format.js';
import styles from './style.module.css';

export function RunEvidence({ session }) {
  const { product = '', runUid = '' } = useParams();
  const [params, setParams] = useSearchParams();
  const grant = session.products.find(item => item.product === product && item.permissions.includes('drill'));
  const testUid = params.get('test') || '';
  const offset = testUid ? 0 : Number(params.get('offset') || 0);
  const runQuery = new URLSearchParams({ offset, ...(testUid && { test_uid: testUid }) });
  const result = useQuery({ queryKey: ['evidence', session.userId, product, runUid, offset, testUid],
    enabled: Boolean(grant && runUid), queryFn: () => api('/api/products/' + product + '/runs/' + runUid + '?' + runQuery) });
  if (!grant) return <Status error>This run is outside your access scope.</Status>;
  if (result.isPending) return <Status>Loading test evidence…</Status>;
  if (result.isError) return <Status error>{result.error.message}</Status>;
  const { context, run, tests, source, hasMore } = result.data;
  const facility = params.get('facility');
  const fromBrowser = params.get('from') === 'browser';
  const fromFailure = product === 'G548' && params.get('from') === 'failure';
  const previous = new URLSearchParams(params);
  previous.delete('from'); previous.delete('offset'); previous.delete('test');
  const runOffset = previous.get('runOffset');
  previous.delete('runOffset');
  if (runOffset) previous.set('offset', runOffset);
  const returnTo = fromFailure ? '/workspace/products/G548/weekly?' + new URLSearchParams({ week: params.get('week') || '' }) + '#failure-analysis'
    : fromBrowser ? '/workspace/runs?' + previous : '/products/' + product + (facility ? '?facility=' + facility : '');
  const returnLabel = fromFailure ? 'Back to failure analysis' : fromBrowser ? 'Back to production runs' : 'Back to ' + product;
  return <>
    <div className={styles.crumb}><Link to={returnTo}>{returnLabel}</Link></div>
    <h1>Run and test evidence</h1>
    <p className={styles.muted}>{[product, context.facility, context.sku, context.serial].filter(Boolean).join(' · ')}</p>
    <section className={styles.panel}><h2>Production and MODS results</h2>
      <dl className={styles.definitions}><dt>Station result</dt><dd>{context.stationResult || '—'}</dd>
        <dt>MODS result</dt><dd>{rc(context.rc, context.rcText)}</dd><dt>Started (UTC)</dt><dd>{context.startedUtc || '—'}</dd>
        <dt>Published run configuration</dt><dd>{run?.script || (run ? 'Script not recorded' : 'Run detail awaiting publication')}</dd></dl>
    </section>
    <section className={styles.panel}><h2>{testUid ? 'Selected test' : 'Individual tests'}</h2>
      {testUid && <button type="button" onClick={() => {
        const next = new URLSearchParams(params); next.delete('test'); next.delete('offset'); setParams(next);
      }}>View all tests in this run</button>}
      {!tests.length && <Status>{run ? 'No tests were published for this run.' : 'Test detail is awaiting publication.'}</Status>}
      {tests.length > 0 && <div className={styles.scroll}><table><thead><tr><th>Source index</th><th>Test number</th><th>Test</th><th>Test result</th><th>Duration (µs)</th><th>Sensor evidence</th></tr></thead>
        <tbody>{tests.map(test => <tr key={test.testUid}><td>{test.sourceIndex}</td><td>{test.testNumber ?? '—'}</td><td>{test.name || '—'}</td>
          <td>{rc(test.rc, test.rcText)}</td><td>{amount(test.durationUs)}</td><td>{test.hasSensorEvidence ? 'Registered' : 'Unavailable for this test'}</td></tr>)}</tbody>
      </table></div>}
      {(hasMore || offset > 0) && <Pagination offset={offset} hasMore={hasMore} onPage={page => {
        const next = new URLSearchParams(params); next.set('offset', String(page)); setParams(next);
      }}/>}
    </section>
    <section className={styles.panel}><h2>Source trace</h2>
      {source ? <dl className={styles.definitions}><dt>Source ZIP</dt><dd>{source.zip || 'Not registered'}</dd>
        <dt>MLE member</dt><dd>{source.member || 'Not registered'}</dd>
        <dt>Member path SHA-256</dt><dd>{source.memberPathSha256 || '—'}</dd></dl>
        : <Status>Source references require a separate permission.</Status>}
    </section>
  </>;
}
