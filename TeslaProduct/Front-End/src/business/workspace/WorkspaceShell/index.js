import { useEffect, useState } from 'react';
import { Link, matchPath, NavLink, useLocation } from 'react-router-dom';
import { productCatalogPath, productMenuItems, productReportsRoot } from '../../../router/productRoutes.js';
import { WorkspaceHeader } from '../WorkspaceHeader/index.js';
import styles from './style.module.css';

export function WorkspaceShell({ session, children }) {
  const { pathname } = useLocation();
  const activeReport = matchPath(productReportsRoot + '/:product/*', pathname);
  const inProducts = Boolean(activeReport || matchPath(productCatalogPath + '/*', pathname));
  const [productsOpen, setProductsOpen] = useState(inProducts);
  const productFolders = productMenuItems(session);

  useEffect(() => {
    if (inProducts) setProductsOpen(true);
  }, [pathname, inProducts]);

  return <><WorkspaceHeader session={session}/><div className={styles.shell}>
    <nav className={styles.nav} aria-label="Workspace navigation">
      <p className={styles.navLabel}>PRODUCT WORKSPACE</p>
      {Boolean(session.weeklyProducts?.length) && <NavLink to="/workspace/dashboard">My Dashboard</NavLink>}
      <div>
        <button type="button" className={styles.productMenuToggle} aria-expanded={productsOpen}
          aria-controls="workspace-product-menu" onClick={() => setProductsOpen(open => !open)}>My Products</button>
        <ul id="workspace-product-menu" className={styles.productFolders} hidden={!productsOpen}>
          <li><NavLink end to={productCatalogPath}>Overview</NavLink></li>
          {productFolders.map(({ product, path, sections }) => <li key={product}>
            {sections.length > 0
              ? <Link className={styles.productFolder} to={path}>{product}</Link>
              : <NavLink end to={path}>{product}</NavLink>}
            {activeReport?.params.product === product && sections.length > 0 &&
              <ul className={styles.productFolders} aria-label={product + ' reports'}>
                {sections.map(([section, label]) => <li key={section}>
                  <NavLink end to={path + '/' + section}>{label}</NavLink>
                </li>)}
              </ul>}
          </li>)}
        </ul>
      </div>
      <NavLink to="/workspace/applications">Application center</NavLink>
      {session.products.some(grant => grant.permissions.includes('drill')) && <NavLink to="/workspace/runs">Production runs</NavLink>}
      {session.canViewOperations && <>
        <p className={styles.navLabel}>OPERATIONS</p>
        <NavLink to="/workspace/operations">Operations</NavLink>
      </>}
      <p className={styles.navLabel}>ACCESS</p>
      <NavLink to="/workspace/request">Request access</NavLink>
      <NavLink to="/workspace/requests">My requests</NavLink>
      {Boolean(session.reviewProducts?.length) && <NavLink to="/workspace/reviews">Product reviews</NavLink>}
      {session.canManage && <><p className={styles.navLabel}>MANAGEMENT</p>
        <NavLink to="/workspace/manage/products">Product directory</NavLink>
        <NavLink to="/workspace/manage/users">Users & effective access</NavLink>
        <NavLink to="/workspace/manage/grants">Grant product access</NavLink>
        <NavLink to="/workspace/manage/roles">Roles & operations</NavLink>
        <NavLink to="/workspace/manage/applications">Applications & dashboards</NavLink>
        <NavLink to="/workspace/manage/audit">Audit log</NavLink>
      </>}
    </nav>
    <main className={styles.content}>{children}</main>
  </div></>;
}
