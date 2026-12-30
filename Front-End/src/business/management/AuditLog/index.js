import { useState } from 'react';
import { MANAGEMENT_API, useResource } from '../../workspace/workspaceApi.js';
import { DataTable } from '../../../common/components/DataTable/index.js';
import { PageTitle } from '../../../common/components/PageTitle/index.js';
import { Panel } from '../../../common/components/Panel/index.js';
import { RemoteState } from '../../../common/components/RemoteState/index.js';
import ui from './style.module.css';

const nameForAction = (event) => event.replaceAll('_', ' ');

export function AuditLog() {
  const [product, setProduct] = useState('');
  const [action, setAction] = useState('');
  const [selectedId, setSelected] = useState(0);
  const list = useResource(MANAGEMENT_API + '/audit?' + new URLSearchParams({ product, action }));
  const selected = list.data?.find(row => row.id === selectedId);
  return <>
    <PageTitle title="Permission audit log" summary="Review application, approval, grant, revocation and configuration changes."/>
    <div className={ui.controls}>
      <label>Product<select value={product} onChange={event => { setProduct(event.target.value); setSelected(0); }}>
        <option value="">All products</option><option>G520</option><option>G548</option>
      </select></label>
      <label>Event<select value={action} onChange={event => { setAction(event.target.value); setSelected(0); }}>
        <option value="">All events</option>{['submitted_request', 'request_approved', 'request_rejected', 'granted_access', 'revoked_grant', 'updated_role_template', 'updated_application']
          .map(event => <option key={event} value={event}>{nameForAction(event)}</option>)}
      </select></label>
    </div>
    <RemoteState result={list}><Panel title="Recent events"><DataTable headers={['Time (UTC)', 'Actor', 'Action', 'Product', 'Subject', '']}
      rows={(list.data || []).map(row => [row.time.slice(0, 19).replace('T', ' '), row.actorName, nameForAction(row.action), row.product || '—',
        row.target, <button onClick={() => setSelected(row.id)}>View event</button>])}/></Panel>
      {selected && <Panel title={nameForAction(selected.action)}>
        <dl className={ui.details}><dt>Reason</dt><dd>{selected.reason || '—'}</dd>
          <dt>Before</dt><dd><pre>{selected.before == null ? '—' : JSON.stringify(selected.before, null, 2)}</pre></dd>
          <dt>After</dt><dd><pre>{selected.after == null ? '—' : JSON.stringify(selected.after, null, 2)}</pre></dd>
        </dl>
      </Panel>}
    </RemoteState>
  </>;
}
