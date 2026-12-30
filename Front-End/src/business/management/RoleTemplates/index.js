import { useState } from 'react';
import { OperationPicker } from '../../access/OperationPicker/index.js';
import { operationText, roleLabels } from '../../access/permissions.js';
import { MANAGEMENT_API, useResource, useWorkspaceAction } from '../../workspace/workspaceApi.js';
import { ActionState } from '../../../common/components/ActionState/index.js';
import { DataTable } from '../../../common/components/DataTable/index.js';
import { PageTitle } from '../../../common/components/PageTitle/index.js';
import { Panel } from '../../../common/components/Panel/index.js';
import { RemoteState } from '../../../common/components/RemoteState/index.js';
import ui from './style.module.css';

export function RoleTemplates() {
  const result = useResource(MANAGEMENT_API + '/roles');
  const action = useWorkspaceAction();
  const [role, setRole] = useState('viewer');
  const [edited, setEdited] = useState(null);
  const operations = edited || result.data?.roles[role] || ['view'];
  return <>
    <PageTitle title="Roles and operations" summary="Maintain reusable operation templates for future access requests and direct grants."/>
    <RemoteState result={result}>
      <Panel title="Role templates">
        <DataTable headers={['Role', 'Operations']} rows={Object.entries(result.data?.roles || {}).map(([name, list]) => [
          roleLabels[name], operationText(list),
        ])}/>
      </Panel>
      <Panel title="Edit a role template">
        <div className={ui.controls}><label>Role<select value={role} onChange={event => { setRole(event.target.value); setEdited(null); }}>
          {Object.keys(result.data?.roles || {}).map(name => <option key={name} value={name}>{roleLabels[name]}</option>)}
        </select></label></div>
        <OperationPicker value={operations} change={setEdited}/>
        <p className={ui.foot}><button className={ui.primary} disabled={!edited || action.isPending} onClick={() => action.mutate({
          path: MANAGEMENT_API + '/roles/' + role, method: 'PUT', body: { operations },
        }, { onSuccess: () => setEdited(null) })}>Save template</button></p>
        <ActionState action={action}/>
      </Panel>
    </RemoteState>
  </>;
}
