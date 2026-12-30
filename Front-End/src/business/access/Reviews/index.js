import { useState } from 'react';
import { operationText } from '../permissions.js';
import { WORKSPACE_API, useResource, useWorkspaceAction } from '../../workspace/workspaceApi.js';
import { ActionState } from '../../../common/components/ActionState/index.js';
import { DataTable } from '../../../common/components/DataTable/index.js';
import { Notice } from '../../../common/components/Notice/index.js';
import { PageTitle } from '../../../common/components/PageTitle/index.js';
import { Panel } from '../../../common/components/Panel/index.js';
import { RemoteState } from '../../../common/components/RemoteState/index.js';
import { State } from '../../../common/components/State/index.js';
import { validThrough } from '../../../common/lib/format.js';
import ui from './style.module.css';

export function Reviews({ session }) {
  const result = useResource(WORKSPACE_API + '/reviews', Boolean(session.reviewProducts?.length));
  const action = useWorkspaceAction();
  const [picked, pick] = useState('');
  const [reason, setReason] = useState('');
  const [status, setStatus] = useState('pending');
  const items = (result.data || []).flatMap(request => request.items.map(item => ({
    request, item, key: request.id + ':' + item.product,
  }))).filter(row => status === 'all' || row.item.status === status);
  const selected = items.find(row => row.key === picked) || items[0];

  if (!session.reviewProducts?.length) return <Notice error>No product review scope is assigned to your account.</Notice>;
  return <>
    <PageTitle title="Product access reviews" summary={'Review scope: ' + session.reviewProducts.join(', ')}/>
    <div className={ui.controls}><label>Decision status<select value={status} onChange={event => {
      setStatus(event.target.value); pick(''); setReason('');
    }}><option value="pending">Pending</option><option value="all">All decisions</option></select></label></div>
    <RemoteState result={result}>
      <Panel title="Assigned review items">
        <DataTable headers={['Request', 'Applicant', 'Product', 'Requested operations', 'Status', '']} rows={items.map(row => [
          row.request.id, row.request.applicant, row.item.product, operationText(row.item.operations), <State value={row.item.status}/>,
          <button onClick={() => { pick(row.key); setReason(''); }}>Review item</button>,
        ])} empty="There are no items in this review scope."/>
      </Panel>
      {selected && <Panel title={selected.request.id + ' · ' + selected.item.product}>
        <dl className={ui.details}><dt>Applicant</dt><dd>{selected.request.applicant}</dd>
          <dt>Valid through (UTC)</dt><dd>{validThrough(selected.request.expiresAt)}</dd>
          <dt>Business reason</dt><dd>{selected.request.reason}</dd>
          <dt>Requested operations</dt><dd>{operationText(selected.item.operations)}</dd>
          {selected.item.decision && <><dt>Decision reason</dt><dd>{selected.item.decision}</dd></>}</dl>
        {selected.item.status === 'pending' && <div className={ui.stack}>
          <label>Decision reason<textarea className={ui.textarea} maxLength={2000} value={reason} onChange={event => setReason(event.target.value)}/></label>
          <div className={ui.foot}>
            {['rejected', 'approved'].map(decision => <button key={decision}
              className={decision === 'approved' ? ui.primary : ui.danger} disabled={action.isPending || !reason.trim()}
              onClick={() => action.mutate({
                path: WORKSPACE_API + '/reviews/' + selected.request.id + '/' + selected.item.product,
                body: { decision, reason },
              }, { onSuccess: () => { pick(''); setReason(''); } })}>{decision === 'approved' ? 'Approve ' : 'Reject '}{selected.item.product}</button>)}
          </div>
        </div>}
      </Panel>}
      <ActionState action={action}/>
    </RemoteState>
  </>;
}
