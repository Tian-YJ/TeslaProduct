import { useState } from 'react';
import { useSearchParams } from 'react-router-dom';
import { roleLabels } from '../../access/permissions.js';
import { MANAGEMENT_API, useResource, useWorkspaceAction } from '../../workspace/workspaceApi.js';
import { ActionState } from '../../../common/components/ActionState/index.js';
import { DataTable } from '../../../common/components/DataTable/index.js';
import { PageTitle } from '../../../common/components/PageTitle/index.js';
import { Panel } from '../../../common/components/Panel/index.js';
import { RemoteState } from '../../../common/components/RemoteState/index.js';
import { State } from '../../../common/components/State/index.js';
import ui from './style.module.css';

export function ApplicationSettings() {
  const [params] = useSearchParams();
  const result = useResource(MANAGEMENT_API + '/applications');
  const users = useResource(MANAGEMENT_API + '/users');
  const action = useWorkspaceAction();
  const [filter, setFilter] = useState(params.get('product') || 'all');
  const [picked, setPicked] = useState(null);
  return <>
    <PageTitle title="Applications and dashboards" summary="Configure titles, visibility and application audiences by product." />
    <div className={ui.controls}><label>Product<select value={filter} onChange={event => { setFilter(event.target.value); setPicked(null); }}>
      <option value="all">All products</option><option value="G520">G520</option><option value="G548">G548</option>
    </select></label></div>
    <RemoteState result={result}>
      <Panel title="Application assignments"><DataTable headers={['Product', 'Application', 'Required operation', 'Visibility', 'Audience', '']}
        rows={(result.data || []).filter(row => filter === 'all' || row.product === filter).map(row => [
          row.product, row.title, row.application === 'production' ? 'View dashboard' : 'Drill down',
          <State value={row.visible ? 'enabled' : 'hidden'}/>,
          row.audienceRoles?.length || row.audienceUsers?.length ? 'Assigned roles or users' : 'All eligible users', <button onClick={() => setPicked(row)}>Edit application</button>,
        ])}/></Panel>
      {picked && <Panel title={'Edit ' + picked.product + ' application'}>
        <form className={ui.stack} onSubmit={event => {
          event.preventDefault();
          action.mutate({ path: MANAGEMENT_API + '/applications/' + picked.product + '/' + picked.application,
            method: 'PUT', body: { title: picked.title, visible: Boolean(picked.visible),
              audienceRoles: picked.audienceRoles || [], audienceUsers: picked.audienceUsers || [] } }, { onSuccess: () => setPicked(null) });
        }}>
          <label>Title<input required maxLength={80} value={picked.title} onChange={event => setPicked({ ...picked, title: event.target.value })}/></label>
          <div><label className={ui.choice}><input type="checkbox" checked={Boolean(picked.visible)}
            onChange={event => setPicked({ ...picked, visible: event.target.checked })}/>Show in Application center</label></div>
          <fieldset className={ui.operations}><legend>Audience roles</legend>
            {Object.entries(roleLabels).map(([role, label]) => <label key={role}>
              <input type="checkbox" checked={Boolean(picked.audienceRoles?.includes(role))} onChange={event => {
                const roles = picked.audienceRoles || [];
                setPicked({ ...picked, audienceRoles: event.target.checked ? [...roles, role] : roles.filter(value => value !== role) });
              }}/>{label}</label>)}
          </fieldset>
          <fieldset><legend>Named users</legend><RemoteState result={users}><div className={ui.selection}>
            {(users.data || []).map(user => <label className={ui.choice} key={user.id}>
              <input type="checkbox" checked={Boolean(picked.audienceUsers?.includes(user.id))} onChange={event => {
                const selected = picked.audienceUsers || [];
                setPicked({ ...picked, audienceUsers: event.target.checked ? [...selected, user.id] : selected.filter(value => value !== user.id) });
              }}/>{user.name}</label>)}
          </div></RemoteState></fieldset>
          <p className={ui.muted}>A user can match any selected role or name. Leaving both lists empty includes all users.
            Each application still checks its required product operation.</p>
          <div className={ui.foot}><button type="button" onClick={() => setPicked(null)}>Cancel</button>
            <button type="submit" className={ui.primary} disabled={action.isPending}>Save application</button></div>
        </form>
      </Panel>}
      <ActionState action={action}/>
    </RemoteState>
  </>;
}
