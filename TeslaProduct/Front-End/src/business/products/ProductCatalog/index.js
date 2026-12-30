import { Link, useNavigate, useSearchParams } from 'react-router-dom';
import { operationText } from '../../access/permissions.js';
import { useResource } from '../../workspace/workspaceApi.js';
import { productMenuItems, productReportPath, sortProductCodes } from '../../../router/productRoutes.js';
import { Status } from '../../../common/components/Status/index.js';
import styles from './style.module.css';

export function ProductCatalog({ session }) {
  const navigate = useNavigate();
  const [params, setParams] = useSearchParams();
  const search = params.get('q') || '';
  const term = search.trim().toUpperCase();
  const showPreview = session.showProductCatalogPreview === true;
  const weekly = new Set(session.weeklyProducts || []);
  const showCatalogFallback = showPreview && weekly.size === 0;
  const preview = useResource('/api/workspace/development/product-catalog', showCatalogFallback);
  const grants = new Map(session.products.map(grant => [grant.product, grant]));
  const catalog = new Map((showCatalogFallback ? preview.data?.products ?? [] : []).map(row => [row.product, row]));
  const destinations = new Map(productMenuItems(session).map(({ product, path }) => [product, path]));
  const codes = sortProductCodes(new Set([...destinations.keys(), ...catalog.keys()]));
  const matches = codes.filter(product => product.toUpperCase().includes(term));
  const exact = matches.find(product => product.toUpperCase() === term);
  const destination = destinations.get(exact ?? (term && matches.length === 1 ? matches[0] : undefined));

  function openProduct(event) {
    event.preventDefault();
    if (destination) navigate(destination);
  }

  return <>
    <div className={styles.header}>
      <div><h1>My Products</h1><p className={styles.muted}>{session.role || 'Product access'}</p></div>
      {codes.length > 0 && <form className={styles.search} role="search" aria-label="Product search" onSubmit={openProduct}>
        <input type="search" aria-label="Search products" placeholder="Search products" value={search}
          onChange={event => setParams(event.target.value ? { q: event.target.value } : {}, { replace: true })}/>
        <button type="submit" disabled={!destination}>Open</button>
      </form>}
    </div>
    {showCatalogFallback && preview.isPending && <Status>Loading the development product catalog…</Status>}
    {showCatalogFallback && preview.isError && <Status error>{preview.error.message}</Status>}
    {showCatalogFallback && preview.data && <p className={styles.muted}>
      {codes.length} products · {grants.size} with dashboard access
      {preview.data.source === 'snapshot' && ' · Catalog snapshot ' + preview.data.snapshotDate}
    </p>}
    {!showPreview && !codes.length && <section className={styles.panel}><h2>Product access pending</h2>
      <p>Your identity is verified. Request the product and operations your work requires.</p>
      <Link className={styles.primary} to="/workspace/request">Request product access</Link>
    </section>}
    {codes.length > 0 && matches.length === 0 && <Status>No matching products.</Status>}
    <div className={styles.cards}>{matches.map(product => {
      const grant = grants.get(product);
      const folderPath = productReportPath(product);
      const openFolder = product === 'G548' && weekly.has(product);
      const facilities = catalog.get(product)?.facilities ?? [];
      return <section className={styles.panel} key={product}>
        <h2>{weekly.has(product) ? <Link className={styles.folder} to={folderPath}>{product}</Link> : product}</h2>
        {facilities.length > 0 && <p className={styles.muted}>Facilities: {facilities.join(', ')}</p>}
        {openFolder ? <Link className={styles.primary} to={folderPath}>Open product folder</Link> : grant ? <>
          <p>Daily production by facility</p>
          <p className={styles.muted}>{operationText(grant.permissions)}</p>
          <Link className={styles.primary} to={'/products/' + product}>Open dashboard</Link>
        </> : !weekly.has(product) && <p className={styles.muted}>Catalog preview · Dashboard access unavailable</p>}
      </section>;
    })}</div>
  </>;
}
