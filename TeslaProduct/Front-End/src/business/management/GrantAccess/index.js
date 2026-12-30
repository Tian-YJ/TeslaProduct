import { useState } from 'react';
import { useSearchParams } from 'react-router-dom';
import { OperationPicker } from '../../access/OperationPicker/index.js';
import { operationText, roleLabels, unionOps } from '../../access/permissions.js';
import { MANAGEMENT_API, WORKSPACE_API, useResource, useWorkspaceAction } from '../../workspace/workspaceApi.js';
import { ActionState } from '../../../common/components/ActionState/index.js';
import { DataTable } from '../../../common/components/DataTable/index.js';
import { PageTitle } from '../../../common/components/PageTitle/index.js';
import { Panel } from '../../../common/components/Panel/index.js';
import { RemoteState } from '../../../common/components/RemoteState/index.js';
import { todayUtc } from '../../../common/lib/format.js';
import ui from './style.module.css';

export function GrantAccess({ session }) {
  const [params] = useSearchParams();
  const users = useResource(MANAGEMENT_API + '/users');
  const options = useResource(WORKSPACE_API + '/options');
  const [selectedIds, setIds] = useState(params.get('user') ? [params.get('user')] : []);
  const [names, setNames] = useState('');
  const [product, setProduct] = useState('G520');
  const [operations, setOperations] = useState(['view']);
  const [until, setUntil] = useState('');
  const [reason, setReason] = useState('');
  const [preview, setPreview] = useState(false);
  const action = useWorkspaceAction();
  const selected = (users.data || []).filter(person => person.id !== session.userId && selectedIds.includes(person.id));
  return <>
    <PageTitle title="Grant product access" summary="Review the effective changes before applying a single or bulk grant."/>
    <RemoteState result={users}><RemoteState result={options}>
      <form onSubmit={event => { event.preventDefault(); setPreview(true); }}>
        <Panel title="Users and product">
          <div className={ui.controls}><label>Search users<input value={names} onChange={event => setNames(event.target.value)}/></label>
            <label>Product<select value={product} onChange={event => { setProduct(event.target.value); setPreview(false); }}>
              {options.data?.products.map(p => <option key={p}>{p}</option>)}</select></label>
            <label>Valid through (UTC)<input type="date" value={until} min={todayUtc()} required
              onChange={event => { setUntil(event.target.value); setPreview(false); }}/></label>
          </div>
          <div className={ui.selection}>{(users.data || []).filter(person =>
            person.id !== session.userId && person.name.toLowerCase().includes(names.toLowerCase())).map(person =>
            <label className={ui.choice} key={person.id}>
              <input type="checkbox" checked={selectedIds.includes(person.id)} onChange={event => {
                setIds(event.target.checked ? [...selectedIds, person.id] : selectedIds.filter(id => id !== person.id));
                setPreview(false);
              }}/>{person.name}
            </label>)}</div>
          <p>{selected.length} selected</p>
        </Panel>
        <Panel title="Operations and reason">
          <div className={ui.controls}><label>Role template<select value="" onChange={event => {
            if (event.target.value) { setOperations(options.data.roles[event.target.value]); setPreview(false); }
          }}><option value="">Choose a template</option>
            {Object.keys(options.data?.roles || {}).map(role => <option key={role} value={role}>{roleLabels[role]}</option>)}</select></label></div>
          <div className={ui.stack}><OperationPicker value={operations} change={value => { setOperations(value); setPreview(false); }}/>
            <label>Grant reason<textarea required className={ui.textarea} value={reason} maxLength={2000}
              onChange={event => { setReason(event.target.value); setPreview(false); }}/></label></div>
        </Panel>
        {!preview && <p className={ui.foot}><button type="submit" className={ui.primary}
          disabled={!selected.length || selected.length > 20}>Review changes</button></p>}
      </form>
      {preview && <Panel title={'Access preview · ' + product}>
        <DataTable headers={['User', 'Current operations', 'Proposed effective operations', 'Valid through (UTC)']}
          rows={selected.map(person => {
            const before = person.products.find(row => row.product === product)?.permissions || [];
            return [person.name, operationText(before), operationText(unionOps(before, operations)), until];
          })}/>
        <p className={ui.muted}>Affected users: {selected.length}. Source: Direct grant. The product appears in My products when access becomes effective.</p>
        <p className={ui.foot}><button onClick={() => setPreview(false)}>Back to edit</button>
          <button className={ui.primary} disabled={action.isPending} onClick={() => action.mutate({
            path: MANAGEMENT_API + '/grants', body: { users: selected.map(person => person.id), product, operations, until, reason },
          }, { onSuccess: () => setPreview(false) })}>Confirm grant</button></p>
      </Panel>}
      <ActionState action={action}/>
    </RemoteState></RemoteState>
  </>;
}
