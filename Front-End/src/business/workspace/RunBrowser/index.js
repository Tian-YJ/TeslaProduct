import { Link, useSearchParams } from 'react-router-dom';
import { useResource } from '../workspaceApi.js';
import { DataTable } from '../../../common/components/DataTable/index.js';
import { Notice } from '../../../common/components/Notice/index.js';
import { PageTitle } from '../../../common/components/PageTitle/index.js';
import { Panel } from '../../../common/components/Panel/index.js';
import { RemoteState } from '../../../common/components/RemoteState/index.js';
import ui from './style.module.css';

export function RunBrowser({ session }) {
  const [params, setParams] = useSearchParams();
  const products = session.products.filter(row => row.permissions.includes('drill'));
  const product = products.find(row => row.product === params.get('product')) || products[0];
  const sites = product ? Object.keys(product.factoryZones) : [];
  const facility = params.get('facility') || sites[0] || '';
  const date = params.get('date') || (session.developmentMode ? '2026-11-01' : '');
  const basis = params.get('basis') || 'enterprise';
  const offset = Number(params.get('offset') || '0');
  const filters = new URLSearchParams({ date, basis, facility, offset: String(offset) });
  for (const key of ['sku', 'station', 'serial']) if (params.has(key)) filters.set(key, params.get(key));
  const result = useResource(
    '/api/products/' + (product?.product || '') + '/runs?' + filters, Boolean(product && facility && date),
  );
  function change(key, value) {
    const next = new URLSearchParams(params);
    next.set(key, value);
    if (key === 'product') { next.delete('facility'); next.set('basis', 'enterprise'); }
    if (key !== 'offset') next.delete('offset');
    setParams(next, { replace: true });
  }

  return <>
    <PageTitle title="Production runs" summary="Select a business date and facility, then open a run to review its tests and source trace."/>
    {!product ? <Notice>Drill-down access is required to browse production runs.</Notice> : <>
      <Panel title="Production scope">
        <div className={ui.controls}>
          <label>Product<select value={product.product} onChange={event => change('product', event.target.value)}>
            {products.map(row => <option key={row.product}>{row.product}</option>)}</select></label>
          <label>Business date<input type="date" value={date} onChange={event => change('date', event.target.value)}/></label>
          <label>Date basis<select value={basis} onChange={event => change('basis', event.target.value)}>
            <option value="enterprise">Enterprise time zone ({product.enterpriseZone})</option>
            <option value="factory" disabled={!Object.values(product.factoryZones).every(Boolean)}>Factory-local date</option>
          </select></label>
          <label>Facility<select value={facility} onChange={event => change('facility', event.target.value)}>
            {sites.map(site => <option key={site}>{site}</option>)}</select></label>
        </div>
        <form className={ui.controls} key={product.product} onSubmit={event => {
          event.preventDefault();
          const entries = new FormData(event.currentTarget);
          const next = new URLSearchParams(params);
          for (const key of ['sku', 'station', 'serial']) next.set(key, String(entries.get(key) || '').trim());
          next.delete('offset'); setParams(next);
        }}>
          <label>SKU<input name="sku" defaultValue={params.get('sku') || ''} maxLength={100}/></label>
          <label>Station<input name="station" defaultValue={params.get('station') || ''} maxLength={100}/></label>
          <label>Device serial<input name="serial" defaultValue={params.get('serial') || ''} maxLength={100}/></label>
          <button type="submit">Apply filters</button>
        </form>
      </Panel>
      <Panel title="Published runs">
        {date ? <RemoteState result={result}>
          <DataTable headers={['Device', 'SKU', 'Station', 'Station result', 'Start (UTC)', '']}
            rows={(result.data?.rows || []).map(run => {
              const back = new URLSearchParams(filters);
              if (offset) back.set('runOffset', String(offset));
              back.delete('offset'); back.set('product', product.product); back.set('from', 'browser');
              return [run.serial || '—', run.sku || '—', run.station || '—', run.stationResult || '—', run.startedUtc || '—',
                <Link to={'/products/' + product.product + '/runs/' + run.runUid + '?' + back}>View evidence</Link>];
            })}/>
          <p className={ui.foot}><button disabled={offset <= 0} onClick={() => change('offset', String(offset - 50))}>Previous</button>
            <span>Page {offset / 50 + 1}</span>
            <button disabled={!result.data?.hasMore} onClick={() => change('offset', String(offset + 50))}>Next</button></p>
        </RemoteState> : <Notice>Select a business date to see matching runs.</Notice>}
      </Panel>
    </>}
  </>;
}
