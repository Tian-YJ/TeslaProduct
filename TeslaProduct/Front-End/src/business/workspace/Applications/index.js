import { useState } from 'react';
import { Link } from 'react-router-dom';
import { WORKSPACE_API, useResource } from '../workspaceApi.js';
import { Notice } from '../../../common/components/Notice/index.js';
import { PageTitle } from '../../../common/components/PageTitle/index.js';
import { RemoteState } from '../../../common/components/RemoteState/index.js';
import { State } from '../../../common/components/State/index.js';
import ui from './style.module.css';

export function Applications() {
  const result = useResource(WORKSPACE_API + '/applications');
  const [filter, setFilter] = useState('all');
  const [search, setSearch] = useState('');
  const apps = (result.data || []).filter(app =>
    (filter === 'all' || (filter === 'available' ? app.available : !app.available))
    && (app.title + ' ' + app.product).toLowerCase().includes(search.toLowerCase()));
  return <>
    <PageTitle title="Application center" summary="Open a product dashboard, browse test evidence, or request the operations your work requires."/>
    <div className={ui.controls}>
      <label>Search applications<input type="search" value={search} onChange={event => setSearch(event.target.value)}/></label>
      <label>Access<select value={filter} onChange={event => setFilter(event.target.value)}>
        <option value="all">All</option><option value="available">Available</option><option value="request">Access required</option>
      </select></label>
    </div>
    <RemoteState result={result}>
      {!apps.length && <Notice>No applications match these filters.</Notice>}
      <div className={ui.cards}>{apps.map(app => <article key={app.product + ':' + app.application}>
        <p className={ui.muted}>{app.product}</p><h2>{app.title}</h2>
        <p className={ui.cardCaption}><State value={app.available ? 'available' : 'access required'}/></p>
        <Link className={app.available ? ui.primary : ui.linkButton} to={app.available
          ? app.application === 'production' ? '/products/' + app.product : '/workspace/runs?product=' + app.product
          : '/workspace/request?product=' + app.product + '&application=' + app.application}>
          {app.available ? 'Open application' : 'Request access'}
        </Link>
      </article>)}</div>
    </RemoteState>
  </>;
}
