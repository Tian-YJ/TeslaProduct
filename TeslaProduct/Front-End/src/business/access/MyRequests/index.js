import { Link, useSearchParams } from 'react-router-dom';
import { operationText } from '../permissions.js';
import { WORKSPACE_API, useResource, useWorkspaceAction } from '../../workspace/workspaceApi.js';
import { ActionState } from '../../../common/components/ActionState/index.js';
import { DataTable } from '../../../common/components/DataTable/index.js';
import { PageTitle } from '../../../common/components/PageTitle/index.js';
import { Panel } from '../../../common/components/Panel/index.js';
import { RemoteState } from '../../../common/components/RemoteState/index.js';
import { State } from '../../../common/components/State/index.js';
import { shortDate, validThrough } from '../../../common/lib/format.js';
import ui from './style.module.css';

export function MyRequests() {
  const result = useResource(WORKSPACE_API + '/requests');
  const action = useWorkspaceAction();
  const [params, setParams] = useSearchParams();
  const selected = result.data?.find(row => row.id === params.get('id')) || result.data?.[0];
  return <>
    <PageTitle title="My requests" summary="Track draft, pending and completed decisions separately for each product."
      action={<Link className={ui.primary} to="/workspace/request">New request</Link>}/>
    <RemoteState result={result}>
      <Panel title="Request history"><DataTable headers={['Request', 'Products', 'Created (UTC)', 'Status', '']}
        rows={(result.data || []).map(request => [
          request.id, request.items.map(item => item.product).join(', '), shortDate(request.createdAt),
          <State value={request.status || 'pending'}/>, <button onClick={() => setParams({ id: request.id })}>View details</button>,
        ])} empty="You have no access requests."/></Panel>
      {selected && <Panel title={selected.id}>
        <dl className={ui.details}><dt>Business justification</dt><dd>{selected.reason}</dd>
          <dt>Valid through (UTC)</dt><dd>{validThrough(selected.expiresAt)}</dd></dl>
        <DataTable headers={['Product', 'Requested operations', 'Decision', 'Reviewer / reason', '']} rows={selected.items.map(item => [
          item.product, operationText(item.operations), <State value={item.status}/>,
          [item.reviewer, item.decision].filter(Boolean).join(' · ') || '—',
          ['draft', 'pending'].includes(item.status) ? <button disabled={action.isPending}
            onClick={() => action.mutate({ path: WORKSPACE_API + '/requests/' + selected.id + '/' + item.product + '/withdraw' })}>Withdraw item</button> : '—',
        ])}/>
        {selected.items.some(item => item.status === 'draft') && <p className={ui.foot}>
          <Link className={ui.linkButton} to={'/workspace/request?draft=' + selected.id}>Edit draft</Link><button className={ui.primary}
          disabled={action.isPending} onClick={() => action.mutate({ path: WORKSPACE_API + '/requests/' + selected.id + '/submit' })}>Submit draft</button></p>}
      </Panel>}
      <ActionState action={action}/>
    </RemoteState>
  </>;
}
