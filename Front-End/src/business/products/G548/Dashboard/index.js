import { Link } from 'react-router-dom';
import { DataTable } from '../../../../common/components/DataTable/index.js';
import { Status } from '../../../../common/components/Status/index.js';
import { useResource } from '../../../workspace/workspaceApi.js';
import styles from './style.module.css';

const formatter = new Intl.NumberFormat('en-US');
const number = value => formatter.format(value);

function runsBy(groups, field) {
  const counts = new Map();
  for (const row of groups) counts.set(row[field], (counts.get(row[field]) || 0) + row.runs);
  return [...counts];
}

export function G548Dashboard({ session }) {
  const product = 'G548';
  const result = useResource('/api/workspace/weekly/products/' + product, true, session.userId);
  if (result.isPending) return <Status>Loading product dashboard…</Status>;
  if (result.isError) return <Status error>{result.error.message}</Status>;
  const data = result.data;
  const daily = runsBy(data.groups, 'date').sort(([a], [b]) => a.localeCompare(b));
  const facilities = runsBy(data.groups, 'facility').sort((a, b) => b[1] - a[1]);
  const latest = data.coveredDates.at(-1);
  const categories = [...new Set(data.specialized.map(row => row.category))].sort();
  const peak = Math.max(1, ...daily.map(([, count]) => count));
  const metrics = [
    ['Run records', daily.reduce((sum, [, count]) => sum + count, 0)],
    ['Known facilities', facilities.filter(([name]) => name !== 'UNKNOWN').length],
    ['Distinct run labels', data.labels.length],
  ];
  return <>
    <p><Link to="/products">My Products</Link> / <Link to={'/workspace/products/' + product}>{product}</Link> / Dashboard</p>
    <h1>{product} · Dashboard</h1>
    {session.products?.some(grant => grant.product === product) &&
      <p><Link to={'/products/' + product}>Open live production dashboard</Link></p>}
    <p className={styles.muted}>Databricks snapshot · {data.startDate && data.startDate + ' to ' + data.endDate}{latest && ' · Latest ZIP date ' + latest}</p>
    <div className={styles.cards}>{metrics.map(([label, value]) =>
      <section key={label} className={styles.panel}><h2>{number(value)}</h2><p>{label}</p></section>
    )}</div>
    <section className={styles.section}><h2>Daily run trend</h2>
      <ul className={styles.trend}>{daily.map(([date, count]) =>
        <li key={date}><time dateTime={date}>{date}</time><span aria-hidden="true" className={styles.track}><span style={{width: (count / peak * 100) + '%'}}/></span><strong>{number(count)}</strong></li>
      )}</ul>
    </section>
    <section className={styles.section}><h2>Facility comparison</h2>
      <DataTable headers={['Facility', 'Run records']} rows={facilities.map(([name, count]) => [name, number(count)])}/>
    </section>
    {categories.length > 0 && <section className={styles.section}><h2>Specialized data sources</h2>
      <ul className={styles.names}>{categories.map(name => <li key={name}>{name}</li>)}</ul>
    </section>}
  </>;
}
