import { useState } from 'react';
import { Link } from 'react-router-dom';
import { MANAGEMENT_API, useResource } from '../../workspace/workspaceApi.js';
import { DataTable } from '../../../common/components/DataTable/index.js';
import { PageTitle } from '../../../common/components/PageTitle/index.js';
import { Panel } from '../../../common/components/Panel/index.js';
import { RemoteState } from '../../../common/components/RemoteState/index.js';
import { State } from '../../../common/components/State/index.js';
import ui from './style.module.css';

export function ProductDirectory() {
  const result = useResource(MANAGEMENT_API + '/products');
  const [search, setSearch] = useState('');
  const [pilot, setPilot] = useState(false);
  const found = (result.data || []).filter(row => (!pilot || row.pilot)
    && (row.product + ' ' + row.facilities.join(' ')).toLowerCase().includes(search.toLowerCase()));
  return <>
    <PageTitle title="Product directory" summary="Observed SKU and facility coverage from the current structured database."/>
    <div className={ui.controls}><label>Search products or facilities<input value={search} onChange={event => setSearch(event.target.value)}/></label>
      <label>Scope<select value={pilot ? 'pilot' : 'all'} onChange={event => setPilot(event.target.value === 'pilot')}>
        <option value="all">All observed products</option><option value="pilot">Pilot products</option>
      </select></label>
    </div>
    <RemoteState result={result}><Panel title="Products">
      <DataTable headers={['Product', 'Observed SKUs', 'Facilities with records', 'Access management', '']}
        rows={found.map(row => [row.product, row.skuCount, row.facilities.join(', ') || '—',
          <State value={row.pilot ? 'enabled' : 'catalog only'}/>,
          row.pilot ? <Link to={'/workspace/manage/applications?product=' + row.product}>View applications</Link> : '—'])}/>
    </Panel></RemoteState>
  </>;
}
