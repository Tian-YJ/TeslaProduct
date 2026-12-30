import { useQuery } from '@tanstack/react-query';
import { Responsive, WidthProvider } from 'react-grid-layout';
import { Link, useParams, useSearchParams } from 'react-router-dom';
import { FacilityChart } from '../FacilityChart/index.js';
import { defaultFilter, developmentFilter, useFilters } from '../productFilters.js';
import { Pagination } from '../../../common/components/Pagination/index.js';
import { Status } from '../../../common/components/Status/index.js';
import { api } from '../../../common/lib/api.js';
import { amount } from '../../../common/lib/format.js';
import styles from './style.module.css';

const MetricsGrid = WidthProvider(Responsive);

export function ProductDashboard({ session }) {
  const { product = '' } = useParams();
  const grant = session.products.find(item => item.product === product);
  const filter = useFilters(state => state.filters[product] || (session.developmentMode ? developmentFilter : defaultFilter));
  const setFilter = useFilters(state => state.setFilter);
  const [params, setParams] = useSearchParams();
  const selectedFacility = params.get('facility') || '';
  const offset = Number(params.get('offset') || 0);
  const factoryReady = Boolean(grant && Object.values(grant.factoryZones).every(Boolean));

  const daily = useQuery({
    queryKey: ['daily', product, filter], enabled: Boolean(grant), refetchInterval: 60000,
    queryFn: () => api('/api/products/' + product + '/daily?' + new URLSearchParams(filter)),
  });
  const query = new URLSearchParams({ date: daily.data?.date ?? '', basis: filter.basis, facility: selectedFacility, offset: String(offset) });
  const canDrill = Boolean(grant?.permissions.includes('drill'));
  const runs = useQuery({
    queryKey: ['runs', product, query.toString()],
    enabled: canDrill && Boolean(selectedFacility && daily.data?.date),
    queryFn: () => api('/api/products/' + product + '/runs?' + query),
  });

  if (!grant) return <Status error>This product is outside your access scope.</Status>;
  const data = daily.isError ? undefined : daily.data;
  const update = (patch) => { setFilter(product, { ...filter, ...patch }); setParams({}); };
  return <>
    <div className={styles.crumb}><Link to="/products">My products</Link> / {
      product === 'G548' && session.weeklyProducts?.includes(product)
        ? <Link to="/workspace/products/G548">{product}</Link>
        : product
    }</div>
    <h1>{product} production dashboard</h1>
    {product !== 'G548' && <>
      <p className={styles.muted}>Daily comparison across facilities</p>
      {session.publicOrigin && <p className={styles.muted}>
        Domain sign-in: <a href={session.publicOrigin + '/'}>
          {session.publicOrigin + '/'}
        </a>
      </p>}
      {session.serverIpOrigin && <p className={styles.muted}>
        Server IP sign-in: <a href={session.serverIpOrigin + '/'}>
          {session.serverIpOrigin + '/'}
        </a> · {session.developmentLanEnabled ? 'Development access code required' : 'FastAPI listens on localhost'}
      </p>}
    </>}
    <div className={styles.filters}>
      <label>Business date<input type="date" value={filter.date || data?.date || ''} onChange={event => update({ date: event.target.value })}/></label>
      <label>Date basis<select value={filter.basis} onChange={event => update({ basis: event.target.value })}>
        <option value="enterprise">Enterprise time zone ({grant.enterpriseZone})</option>
        <option value="factory" disabled={!factoryReady}>Factory-local dates</option>
      </select></label>
      <button onClick={() => update({ date: '' })}>Latest data</button>
      <button onClick={() => void daily.refetch()}>Refresh</button>
    </div>
    {!factoryReady && <p className={styles.muted}>Factory-local dates are available after facility time zones are configured.</p>}
    {daily.isPending && <Status>Loading published production records…</Status>}
    {daily.isError && <Status error>{daily.error.message}</Status>}
    {data && <>
      <MetricsGrid layouts={{
        lg: ['FPY', 'APY', 'LPY'].map((i, x) => ({ i, x, y: 0, w: 1, h: 1 })),
        sm: ['FPY', 'APY', 'LPY'].map((i, y) => ({ i, x: 0, y, w: 1, h: 1 })),
      }} breakpoints={{ lg: 730, sm: 0 }} cols={{ lg: 3, sm: 1 }} rowHeight={89}
        margin={[12, 10]} containerPadding={[0, 0]} isDraggable={false} isResizable={false} useCSSTransforms={false}>
        {['FPY', 'APY', 'LPY'].map(metric => <div className={styles.panel} key={metric}><h2>{metric}</h2><span className={styles.badge}>Pending integration</span></div>)}
      </MetricsGrid>
      <section className={styles.panel}>
        <div className={styles.split}><h2>Daily facility comparison</h2><small>Queried {new Date(data.queriedAt).toLocaleString('en')}</small></div>
        <div className={styles.scroll}><table>
          <thead><tr><th>Facility</th><th>Time zone</th><th>Tested devices</th><th>Recorded MODS runs</th><th>Coverage</th>{canDrill && <th>Evidence</th>}</tr></thead>
          <tbody>{data.rows.map(row => <tr key={row.facility}>
            <th scope="row">{row.facility}</th><td>{row.timeZone}</td><td>{amount(row.devices)}</td><td>{amount(row.modRuns)}</td>
            <td>{row.devices === null ? 'No matched data' : 'Published board records'}</td>
            {canDrill && <td>{row.modRuns ? <button onClick={() => setParams({ facility: row.facility })}>View runs</button> : '—'}</td>}
          </tr>)}</tbody>
        </table></div>
      </section>
      <section className={styles.panel}><h2>Tested devices by facility</h2><FacilityChart rows={data.rows}/></section>
      <section className={styles.panel}><h2>Product test focus</h2>
        <p>{product === 'G520' ? 'Station results, SetPState, FuseCheck and other executed tests.' :
          'Thermal, NVLink and run-level findings where corresponding evidence is available.'}</p>
        <p className={styles.muted}>Available evidence is reported for the selected run.</p>
      </section>
    </>}
    {canDrill && selectedFacility && data && <section className={styles.panel}>
      <h2>{selectedFacility} · production runs</h2>
      {runs.isPending && <Status>Loading runs…</Status>}
      {runs.isError && <Status error>{runs.error.message}</Status>}
      {runs.data && !runs.isError && <><div className={styles.scroll}><table>
        <thead><tr><th>Device</th><th>SKU</th><th>Station</th><th>Station result</th><th>Started (UTC)</th><th>Evidence</th></tr></thead>
        <tbody>{runs.data.rows.map((run, i) => <tr key={run.runUid + ':' + i}><td>{run.serial || '—'}</td><td>{run.sku || '—'}</td>
          <td>{run.station || '—'}</td><td>{run.stationResult || '—'}</td><td>{run.startedUtc || '—'}</td>
          <td><Link to={'/products/' + product + '/runs/' + run.runUid + '?facility=' + selectedFacility}>View run</Link></td>
        </tr>)}</tbody>
      </table></div>{!runs.data.rows.length && <Status>No matching published runs.</Status>}
      <Pagination offset={offset} hasMore={runs.data.hasMore} onPage={page => setParams({ facility: selectedFacility, offset: String(page) })}/></>}
    </section>}
  </>;
}
