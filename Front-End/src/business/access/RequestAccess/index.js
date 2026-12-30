import { useEffect, useState } from 'react';
import { useNavigate, useSearchParams } from 'react-router-dom';
import { OperationPicker } from '../OperationPicker/index.js';
import { roleLabels } from '../permissions.js';
import { WORKSPACE_API, useResource, useWorkspaceAction } from '../../workspace/workspaceApi.js';
import { ActionState } from '../../../common/components/ActionState/index.js';
import { Notice } from '../../../common/components/Notice/index.js';
import { PageTitle } from '../../../common/components/PageTitle/index.js';
import { Panel } from '../../../common/components/Panel/index.js';
import { RemoteState } from '../../../common/components/RemoteState/index.js';
import { todayUtc, validThrough } from '../../../common/lib/format.js';
import ui from './style.module.css';

export function RequestAccess({ session }) {
  const [params] = useSearchParams();
  const picked = params.get('product') || '';
  const draftId = params.get('draft') || '';
  const drafts = useResource(WORKSPACE_API + '/requests', Boolean(draftId));
  const draftRecord = drafts.data?.find(row => row.id === draftId && row.items.some(item => item.status === 'draft'));
  const role = params.get('application') === 'evidence' ? 'analyst' : 'viewer';
  const result = useResource(WORKSPACE_API + '/options');
  const [selections, setSelections] = useState(
    picked === 'G520' || picked === 'G548' ? { [picked]: role === 'analyst' ? ['view', 'drill'] : ['view'] } : {},
  );
  const [until, setUntil] = useState('');
  const [reason, setReason] = useState('');
  const action = useWorkspaceAction();
  const navigate = useNavigate();
  const [requestKey] = useState(() => globalThis.crypto.randomUUID());

  useEffect(() => {
    if (!draftRecord) return;
    setSelections(Object.fromEntries(draftRecord.items.filter(item => item.status === 'draft').map(item => [item.product, item.operations])));
    setUntil(validThrough(draftRecord.expiresAt));
    setReason(draftRecord.reason);
  }, [draftRecord]);

  function save(draft) {
    action.mutate({
      path: WORKSPACE_API + '/requests' + (draftId ? '/' + draftId : ''),
      method: draftId ? 'PUT' : 'POST',
      body: { until, reason, draft, idempotencyKey: requestKey,
        items: Object.entries(selections).map(([product, operations]) => ({ product, operations })) },
    }, { onSuccess: value => navigate('/workspace/requests?id=' + value.id) });
  }

  if (draftId && drafts.isPending) return <Notice>Loading draft…</Notice>;
  if (draftId && !draftRecord) return <Notice error>{drafts.error?.message || 'This draft is unavailable.'}</Notice>;
  return <>
    <PageTitle title={draftId ? 'Edit access draft' : 'Request product access'} summary="Each product item is reviewed by an authorized product approver."/>
    <Panel title="Applicant"><p>{session.displayName}</p><p className={ui.muted}>Signed-in enterprise identity</p></Panel>
    <RemoteState result={result}>
      <form onSubmit={event => { event.preventDefault(); save(false); }}>
        <Panel title="Product scope and operations">
          <div className={ui.stack}>{result.data?.products.map(product => <div key={product} className={ui.stack}>
            <label className={ui.choice}>
              <input type="checkbox" checked={Boolean(selections[product])} onChange={event => {
                const next = { ...selections };
                if (event.target.checked) next[product] = ['view']; else delete next[product];
                setSelections(next);
              }}/>{product}
            </label>
            {selections[product] && <>
              <div className={ui.controls}><label>Template for {product}<select value="" onChange={event => {
                if (event.target.value) setSelections({ ...selections, [product]: result.data.roles[event.target.value] });
              }}>
                <option value="">Choose a role template</option>
                {Object.keys(result.data.roles).map(key => <option key={key} value={key}>{roleLabels[key]}</option>)}
              </select></label></div>
              <OperationPicker value={selections[product]} change={operations => setSelections({ ...selections, [product]: operations })}/>
            </>}
          </div>)}</div>
        </Panel>
        <Panel title="Access period and justification">
          <div className={ui.stack}>
            <label>Valid through (UTC)<input type="date" min={todayUtc()} required value={until} onChange={event => setUntil(event.target.value)}/></label>
            <label>Business justification<textarea className={ui.textarea} required maxLength={2000} value={reason} onChange={event => setReason(event.target.value)}/></label>
          </div>
        </Panel>
        <ActionState action={action}/>
        <div className={ui.foot}>
          {!draftId && <button type="button" disabled={action.isPending || !until || !reason.trim() || !Object.keys(selections).length}
            onClick={() => save(true)}>Save draft</button>}
          <button type="submit" className={ui.primary} disabled={action.isPending || !Object.keys(selections).length}>
            {draftId ? 'Save changes' : 'Submit request'}
          </button>
        </div>
      </form>
    </RemoteState>
  </>;
}
