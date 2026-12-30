import { useState } from 'react';
import { Link } from 'react-router-dom';
import { operationText, unionOps } from '../../access/permissions.js';
import { MANAGEMENT_API, useResource, useWorkspaceAction } from '../../workspace/workspaceApi.js';
import { ActionState } from '../../../common/components/ActionState/index.js';
import { DataTable } from '../../../common/components/DataTable/index.js';
import { PageTitle } from '../../../common/components/PageTitle/index.js';
import { Panel } from '../../../common/components/Panel/index.js';
import { RemoteState } from '../../../common/components/RemoteState/index.js';
import { validThrough } from '../../../common/lib/format.js';
import ui from './style.module.css';

export function Users({ session }) {
  const [text, setText] = useState('');
  const [search, setSearch] = useState('');
  const [picked, pick] = useState('');
  const [pendingRevoke, setPendingRevoke] = useState(null);
  const [reason, setReason] = useState('');
  const action = useWorkspaceAction();
  const result = useResource(MANAGEMENT_API + '/users?search=' + encodeURIComponent(search));
  const selected = result.data?.find(user => user.id === picked) || result.data?.[0];
  const grant = selected?.managedGrants.find(row => row.id === pendingRevoke);
  const other = grant && selected ? unionOps(
    selected.products.find(row => row.product === grant.product)?.inheritedOperations || [],
    ...selected.managedGrants.filter(row => row.product === grant.product && row.id !== grant.id).map(row => row.operations),
  ) : [];

  return <>
    <PageTitle title="Users and effective access" summary="Inspect operations, expiry dates, and the sources of each user's current access."
      action={<Link className={ui.primary} to="/workspace/manage/grants">Grant access</Link>}/>
    <form className={ui.controls} onSubmit={event => { event.preventDefault(); setSearch(text); }}>
      <label>Search users<input value={text} onChange={event => setText(event.target.value)}/></label><button type="submit">Search</button>
    </form>
    <RemoteState result={result}>
      <Panel title="Registered users"><DataTable headers={['Name', 'Role', 'Authorized products', '']} rows={(result.data || []).map(user => [
        user.name, user.canManage ? 'Platform administrator' : user.reviewProducts.length ? 'Product approver' : user.role || 'Product user',
        user.products.map(row => row.product).join(', ') || '—', <button onClick={() => {
          pick(user.id); setPendingRevoke(null); setReason('');
        }}>View access</button>,
      ])}/></Panel>
      {selected && <Panel title={selected.name + ' · effective access'}>
        <DataTable headers={['Product', 'Operations', 'Sources']} rows={selected.products.map(row => [
          row.product, operationText(row.permissions), row.sources?.join(', ') || '—',
        ])}/>
        {selected.id !== session.userId && <Link to={'/workspace/manage/grants?user=' + selected.id}>Grant product access to this user</Link>}
        <h3>Managed grants</h3>
        <DataTable headers={['Product', 'Operations', 'Source', 'Valid through (UTC)', '']} rows={selected.managedGrants.map(row => [
          row.product, operationText(row.operations), row.source, validThrough(row.expires),
          <button onClick={() => { setPendingRevoke(row.id); setReason(''); }}>Review revocation</button>,
        ])}/>
        {grant && <section className={ui.review}>
          <h3>Revoke {grant.source} · {grant.product}</h3>
          <p>Access kept through other active sources: {operationText(other)}.</p>
          <p>Subsequent requests use the updated effective permissions.</p>
          <label>Revocation reason<textarea className={ui.textarea} value={reason} maxLength={2000} onChange={event => setReason(event.target.value)}/></label>
          <div className={ui.foot}><button onClick={() => setPendingRevoke(null)}>Cancel</button>
            <button className={ui.danger} disabled={!reason.trim() || action.isPending}
              onClick={() => action.mutate({ path: MANAGEMENT_API + '/grants/' + grant.id + '/revoke', body: { reason } },
                { onSuccess: () => { setPendingRevoke(null); setReason(''); } })}>Confirm revocation</button></div>
        </section>}
        <ActionState action={action}/>
      </Panel>}
    </RemoteState>
  </>;
}
