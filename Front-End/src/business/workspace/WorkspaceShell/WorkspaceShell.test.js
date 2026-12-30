import assert from 'node:assert/strict';
import { test } from 'node:test';
import { render } from '../../../../test/render.js';
import { WorkspaceShell } from './index.js';

test('WorkspaceShell limits management navigation to administrators', () => {
  const session = { products: [], canManage: false };
  const markup = render(<WorkspaceShell session={session}>Workspace content</WorkspaceShell>);
  assert.match(markup, /Workspace content/);
  assert.doesNotMatch(markup, /Audit log/);
  assert.match(render(<WorkspaceShell session={{ ...session, canManage: true }} />), /Audit log/);
});

test('WorkspaceShell exposes operations separately from product and administrator permissions', () => {
  const analyst = { products: [], weeklyProducts: ['G548'], canManage: true, canViewOperations: false };
  const technical = { products: [], weeklyProducts: [], canManage: false, canViewOperations: true };
  assert.match(render(<WorkspaceShell session={analyst}/>), /href="\/workspace\/dashboard">My Dashboard/);
  assert.doesNotMatch(render(<WorkspaceShell session={analyst}/>), /href="\/workspace\/operations"/);
  assert.match(render(<WorkspaceShell session={technical}/>), /href="\/workspace\/operations">Operations/);
  assert.doesNotMatch(render(<WorkspaceShell session={technical}/>), /href="\/workspace\/dashboard"/);
});

test('WorkspaceShell shows G548 reports in menu order inside the authorized product folder', () => {
  const session = { products: [], weeklyProducts: ['G520', 'G548'] };
  const folderPath = '/workspace/products/G548';
  const menuLinks = [...render(<WorkspaceShell session={session}/>, { url: folderPath + '/dashboard' })
    .matchAll(/href="\/workspace\/products\/G(?:520|548)(?:\/[^"]+)?"[^>]*>([^<]+)<\/a>/g)]
    .map(link => link[1]);

  assert.deepEqual(menuLinks, ['G548', 'Dashboard', 'Daily', 'Weekly', 'Monthly', 'Quarterly', 'G520']);
  assert.doesNotMatch(render(<WorkspaceShell session={{ products: [] }}/>, { url: folderPath }), /\/workspace\/products\/G548/);
});

test('My Products derives its folders and direct links from the account', () => {
  const session = {
    products: [{ product: 'G520', permissions: ['view'] }, { product: 'G540', permissions: ['view'] }],
    weeklyProducts: ['G520'],
  };
  const markup = render(<WorkspaceShell session={session}/>, { url: '/workspace/products/G520/weekly' });

  assert.match(markup, /aria-expanded="true" aria-controls="workspace-product-menu">My Products/);
  assert.match(markup, /href="\/products">Overview/);
  assert.match(markup, /href="\/workspace\/products\/G520\/weekly">Weekly/);
  assert.match(markup, /href="\/products\/G540">G540/);
  assert.doesNotMatch(markup, /\/workspace\/products\/G520\/dashboard|\/workspace\/products\/G548/);
});
