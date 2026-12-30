import { useState } from 'react';
import { Link, Navigate, Outlet, useParams } from 'react-router-dom';
import { DataTable } from '../../../common/components/DataTable/index.js';
import { Status } from '../../../common/components/Status/index.js';
import { G548Daily } from '../../products/G548/Daily/index.js';
import { G548Dashboard } from '../../products/G548/Dashboard/index.js';
import { NvlinkFailureMeasurements } from '../../products/G548/TestReport/index.js';
import { G548Weekly } from '../../products/G548/Weekly/index.js';
import { productReportPath, productReportSections } from '../../../router/productRoutes.js';
import { useResource } from '../workspaceApi.js';
import styles from './style.module.css';

const formatter = new Intl.NumberFormat('en-US');
const number = value => formatter.format(value);
const total = (rows, field) => rows.reduce((sum, row) => sum + row[field], 0);
const dateRange = data => data?.startDate ? data.startDate + ' to ' + data.endDate : '';

function Summary({ metrics }) {
  return <div className={styles.cards}>{metrics.map(([label, value]) =>
    <section key={label} className={styles.panel}><h2>{number(value)}</h2><p>{label}</p></section>
  )}</div>;
}

export function WeeklyDashboard({ session }) {
  const products = session.weeklyProducts || [];
  const result = useResource('/api/workspace/weekly', products.length > 0, [session.userId, ...products]);
  if (!products.length) return <><h1>My Dashboard</h1><Status>No weekly product data is available for your account.</Status></>;
  if (result.isPending) return <Status>Loading the weekly dashboard…</Status>;
  if (result.isError) return <Status error>{result.error.message}</Status>;
  const data = result.data;
  return <>
    <h1>My Dashboard</h1>
    <p className={styles.muted}>Product overview · {dateRange(data)}</p>
    <Summary metrics={[['Authorized products', data.products.length], ['Known facilities', data.facilities], ['Run records', data.runs]]}/>
    <section className={styles.section}><h2>Product coverage</h2>
      <DataTable headers={['Product', 'Facilities', 'Run records', 'Latest ZIP date']} rows={data.products.map(row => [
        <Link to={productReportPath(row.product)}>{row.product}</Link>,
        number(row.facilities.length), number(row.runs), row.latestZipDate,
      ])}/>
    </section>
    <section className={styles.section}><h2>Daily product run records</h2>
      <DataTable headers={['ZIP date', 'Run records']} rows={data.daily.map(row => [row.date, number(row.runs)])}/>
    </section>
  </>;
}

function FolderLinks({ links }) {
  return <div className={styles.cards}>{links.map(([to, title]) =>
    <section className={styles.panel} key={to}><h2><Link className={styles.folder} to={to}>{title}</Link></h2></section>
  )}</div>;
}

export function WeeklyProductAccess({ session }) {
  const { product } = useParams();
  return session.weeklyProducts?.includes(product)
    ? <Outlet/>
    : <Status error>You do not have access to this product.</Status>;
}

export function WeeklyProduct({ session }) {
  const { product, period } = useParams();
  const folders = productReportSections(product);
  if (!period && folders.dashboard) return <Navigate replace to="dashboard"/>;
  if (!period) return <>
    <p><Link to="/products">My Products</Link> / {product}</p>
    <h1>{product}</h1>
    <FolderLinks links={Object.entries(folders).map(([path, name]) => [productReportPath(product, path), name])}/>
    {session.products.some(grant => grant.product === product) && <p><Link to={'/products/' + product}>Open live production dashboard</Link></p>}
  </>;
  if (!Object.hasOwn(folders, period)) return <Status error>This product folder does not exist.</Status>;
  if (period === 'dashboard') return <G548Dashboard session={session}/>;
  if (product === 'G548' && period === 'daily') return <G548Daily session={session}/>;
  if (product === 'G548' && period === 'weekly') return <G548Weekly session={session}/>;
  return <ProductDetail key={product + '/' + period} product={product} period={period} title={folders[period]} session={session}/>;
}

function calendarRows(groups, periodLabel) {
  const byFacility = new Map();
  for (const row of groups) {
    const summary = byFacility.get(row.facility) || { date: periodLabel, facility: row.facility, zipPaths: 0, mlePaths: 0, runs: 0 };
    summary.zipPaths += row.zipPaths;
    summary.mlePaths += row.mlePaths;
    summary.runs += row.runs;
    byFacility.set(row.facility, summary);
  }
  return [...byFacility.values()].sort((a, b) => a.facility.localeCompare(b.facility));
}

function G548CalendarNvlink({ period, selection, title, facility, session }) {
  const parameter = period === 'quarterly' ? 'quarter' : 'month';
  const path = '/api/products/G548/' + period + '/nvlink-failure-log?' + new URLSearchParams({ [parameter]: selection });
  const result = useResource(path, true, session.userId);
  return <section className={styles.section} aria-label={title + ' NVLink report'}>
    <h2>NVLink</h2>
    {result.isPending && <Status>Loading NVLink measurements…</Status>}
    {result.isError && <Status error>{result.error.message}</Status>}
    {result.data && <NvlinkFailureMeasurements report={result.data} period={period} facility={facility}/>}
  </section>;
}

function ProductDetail({ product, period, title, session }) {
  const [selection, setSelection] = useState('');
  const [facility, setFacility] = useState('');
  const [search, setSearch] = useState('');
  const path = '/api/workspace/weekly/products/' + product;
  const index = useResource(path, true, session.userId);
  const daily = period === 'daily';
  const monthly = period === 'monthly';
  const quarterly = period === 'quarterly';
  const calendar = monthly || quarterly;
  const periodLabel = quarterly ? 'ZIP quarter' : monthly ? 'ZIP month' : 'ZIP date';
  const availableDays = index.data?.dates || [];
  const options = calendar ? [...new Set(availableDays.map(day => quarterly
    ? day.slice(0, 4) + '-Q' + Math.ceil(Number(day.slice(5, 7)) / 3) : day.slice(0, 7)))] : availableDays;
  const selectedPeriod = selection || options.at(-1) || '';
  const query = new URLSearchParams({ date: daily ? selectedPeriod : '', month: monthly ? selectedPeriod : '', facility });
  if (quarterly) query.set('quarter', selectedPeriod);
  const filtered = Boolean((daily || calendar) && selectedPeriod || facility);
  const selected = useResource(path + '?' + query, filtered, session.userId);
  const result = filtered ? selected : index;
  const data = result.data;
  const coveredDays = data?.coveredDates || [];
  const coverage = coveredDays.length ? coveredDays[0] + (coveredDays.length > 1 ? ' to ' + coveredDays.at(-1) : '') : '';
  const groups = calendar ? calendarRows(data?.groups || [], selectedPeriod) : data?.groups || [];
  const term = search.trim().toLowerCase();
  const labels = (data?.labels || []).filter(label => label.toLowerCase().includes(term));
  const specialized = (data?.specialized || []).filter(row => row.name.toLowerCase().includes(term));
  return <>
    <p><Link to="/products">My Products</Link> / <Link to={productReportPath(product)}>{product}</Link> / {title}</p>
    <h1>{product} · {title}</h1>
    <p className={styles.muted}>{calendar ? 'Available snapshot dates' : 'Databricks snapshot'}{coverage ? ' · ' + coverage : ''}</p>
    <div className={styles.filters}>
      {(daily || calendar) && <div><label htmlFor="product-period">{periodLabel}</label>
        <select id="product-period" value={selectedPeriod} onChange={event => setSelection(event.target.value)}>
          {options.map(value => <option key={value}>{value}</option>)}
        </select></div>}
      <div><label htmlFor="weekly-facility">Facility</label>
        <select id="weekly-facility" value={facility} onChange={event => setFacility(event.target.value)}>
          <option value="">All facilities</option>{(index.data?.facilities || []).map(name => <option key={name}>{name}</option>)}
        </select></div>
      <div><label htmlFor="weekly-test-search">Test or sensor</label>
        <input id="weekly-test-search" type="search" value={search} onChange={event => setSearch(event.target.value)}/></div>
    </div>
    {result.isPending && <Status>Loading product data…</Status>}
    {result.isError && <Status error>{result.error.message}</Status>}
    {data && <section className={styles.section}>
      <DataTable headers={[periodLabel, 'Facility', 'ZIP paths', 'MLE paths', 'Run records']}
        rows={groups.map(row => [row.date, row.facility, number(row.zipPaths), number(row.mlePaths), number(row.runs)])}/>
      <h2>Run test labels</h2>
      {labels.length ? <ul className={styles.names}>{labels.map(label => <li key={label}>{label}</li>)}</ul> : <Status>No matching run labels.</Status>}
      <h2>Specialized test and sensor names</h2>
      <DataTable headers={['Source category', 'Field', 'Name']} rows={specialized.map(row => [row.category, row.kind, row.name])}/>
    </section>}
    {product === 'G548' && calendar && selectedPeriod &&
      <G548CalendarNvlink period={period} selection={selectedPeriod} title={title} facility={facility} session={session}/>}
  </>;
}

export function OperationsDirectory({ session }) {
  if (!session.canViewOperations) return <Status error>Your account does not have operations access.</Status>;
  return <><h1>Operations</h1><FolderLinks links={[[ '/workspace/operations/dashboard', 'Dashboard' ]]}/></>;
}

export function OperationsDashboard({ session }) {
  const permitted = session.canViewOperations === true;
  const result = useResource('/api/workspace/operations', permitted, session.userId);
  if (!permitted) return <Status error>Your account does not have operations access.</Status>;
  if (result.isPending) return <Status>Loading operations data…</Status>;
  if (result.isError) return <Status error>{result.error.message}</Status>;
  const data = result.data;
  if (!data.daily.length) return <><h1>Operations Dashboard</h1><Status>No source snapshot is configured.</Status></>;
  const withoutLabel = row => row.runs - row.labeledRuns;
  return <>
    <p><Link to="/workspace/operations">Operations</Link> / Dashboard</p>
    <h1>Operations Dashboard</h1>
    <p className={styles.muted}>Databricks weekly coverage snapshot · {dateRange(data)}</p>
    <Summary metrics={[
      ['ZIP source paths', total(data.daily, 'zipPaths')],
      ['MLE source paths', total(data.daily, 'mlePaths')],
      ['Run records', total(data.daily, 'runs')],
      ['Runs without a test label', data.daily.reduce((count, row) => count + withoutLabel(row), 0)],
    ]}/>
    <section className={styles.section}><h2>Daily ZIP and MLE coverage</h2>
      <DataTable headers={['ZIP date', 'ZIP paths', 'MLE paths', 'Run records', 'Runs without a test label']}
        rows={data.daily.map(row => [row.date, number(row.zipPaths), number(row.mlePaths), number(row.runs), number(withoutLabel(row))])}/>
    </section>
  </>;
}
