import { useQuery } from '@tanstack/react-query';
import { BarChart, LineChart } from 'echarts/charts';
import { GridComponent, LegendComponent, TooltipComponent } from 'echarts/components';
import { init, use } from 'echarts/core';
import { CanvasRenderer } from 'echarts/renderers';
import { useCallback, useEffect, useMemo, useRef, useState } from 'react';
import { Link, useLocation } from 'react-router-dom';
import { DataTable } from '../../../../common/components/DataTable/index.js';
import { Status } from '../../../../common/components/Status/index.js';
import { api } from '../../../../common/lib/api.js';
import styles from './style.module.css';

use([BarChart, LineChart, GridComponent, LegendComponent, TooltipComponent, CanvasRenderer]);

const colors = ['#9c2926', '#927100', '#2464a7', '#427300', '#703aa0', '#a44700', '#176d69', '#694c2a'];
const number = new Intl.NumberFormat('en-US');
const percent = new Intl.NumberFormat('en-US', { style: 'percent', maximumFractionDigits: 2 });
const codePercent = new Intl.NumberFormat('en-US', { style: 'percent', minimumFractionDigits: 2, maximumFractionDigits: 2 });
const axisPercent = new Intl.NumberFormat('en-US', { style: 'percent', maximumSignificantDigits: 3 });
const rates = { first: 'First failure rate', adjusted: 'Adjusted failure rate', final: 'Final failure rate' };
const views = { overview: 'Overview', facility: 'Same station across facilities', station: 'Same facility across stations' };

function rate(failures, attempts, formatter = percent) {
  if (!attempts) return '—';
  const proportion = failures / attempts;
  return proportion > 0 && proportion < 0.0001 ? '<0.01%' : formatter.format(proportion);
}

function utcTimestamp(micros) {
  return micros ? new Date(micros / 1000).toISOString().slice(0, 19).replace('T', ' ') : '—';
}

function FailurePareto({ items, selectedKey, onSelect, byCode }) {
  const element = useRef(null);
  useEffect(() => {
    const chart = init(element.current);
    const categoryAxis = {
      type: 'category', data: items.map(item => item.label),
      axisLabel: { width: 68, overflow: 'truncate', interval: 0 },
    };
    const countAxis = { type: 'value', name: 'Failures', minInterval: 1,
      axisLabel: { formatter: value => number.format(value) } };
    const shareAxis = { type: 'value', min: 0, max: 1, interval: 0.25, name: 'Cumulative share',
      axisLabel: { formatter: value => percent.format(value) }, splitLine: { show: false } };
    chart.setOption({
      animation: false,
      grid: byCode ? { left: 72, right: 94, top: 38, bottom: 35 } : { left: '38%', right: 32, top: 55, bottom: 51 },
      tooltip: {
        trigger: 'axis', renderMode: 'richText',
        formatter: series => {
          const item = items[series[0]?.dataIndex];
          if (!item) return '';
          return `${item.label}\n${number.format(item.failures)} failures\n${percent.format(item.cumulativeShare)} cumulative`;
        },
      },
      xAxis: byCode ? categoryAxis : [
        { ...countAxis, nameLocation: 'middle', nameGap: 30 },
        { ...shareAxis, position: 'top', nameLocation: 'middle', nameGap: 29 },
      ],
      yAxis: byCode ? [countAxis, { ...shareAxis, position: 'right' }] : {
        ...categoryAxis, inverse: true,
        axisLabel: { width: Math.min(Math.floor(element.current.clientWidth * 0.35), 350), overflow: 'truncate' },
      },
      series: [
        { type: 'bar', name: 'Failures', barMaxWidth: byCode ? 44 : 19,
          label: byCode ? { show: true, position: 'top', formatter: item => number.format(item.value) } : undefined,
          data: items.map(item => ({
          value: item.failures,
          itemStyle: { color: !item.key ? '#79838b' : item.key === selectedKey ? '#2c4d00' : '#557900' },
          cursor: item.key ? 'pointer' : 'default',
        })) },
        { type: 'line', name: 'Cumulative share', ...(byCode ? { yAxisIndex: 1 } : { xAxisIndex: 1 }), symbolSize: 6, silent: true,
          itemStyle: { color: '#2464a7' }, data: items.map(item => item.cumulativeShare) },
      ],
    });
    chart.on('click', { seriesType: 'bar' }, ({ dataIndex }) => {
      const key = items[dataIndex]?.key;
      if (key) onSelect(key);
    });
    const observer = new ResizeObserver(() => {
      chart.resize();
      if (!byCode) chart.setOption({ yAxis: { axisLabel: { width: Math.min(Math.floor(element.current.clientWidth * 0.35), 350) } } });
    });
    observer.observe(element.current);
    return () => {
      observer.disconnect();
      chart.dispose();
    };
  }, [items, selectedKey, onSelect, byCode]);
  return <div className={styles.chartScroll}><div ref={element} className={styles.pareto}
    style={byCode ? { height: 290, minWidth: Math.max(520, 164 + items.length * 48) }
      : { height: 132 + items.length * 29 }} role="img" aria-label="Ranked failures and cumulative share"/></div>;
}

function FailureHeatmap({ items, matrix, focus, onSelect, axis, comparison }) {
  const value = cell => comparison ? (cell.attempts ? cell.failures / cell.attempts : 0) : cell.failures;
  const itemKeys = new Set(items.map(item => item.key));
  const rows = matrix.map(row => ({ group: row[axis], attempts: row.attempts,
    cells: new Map(row.cells.map(cell => [cell.key, cell])) }));
  const maximum = Math.max(0, ...matrix.flatMap(row => row.cells.filter(cell => itemKeys.has(cell.key)).map(value))) || 1;
  return <div className={styles.chartScroll}>
    <table className={comparison ? `${styles.heatmap} ${styles.codeMatrix}` : styles.heatmap}
      style={comparison ? { minWidth: 95 + rows.length * 90 } : undefined}
      aria-label={comparison ? `Error codes by ${axis}` : 'Failures by item and facility'}>
      <thead><tr><th scope="col">{comparison ? 'Error code' : 'Failure item'}</th>
        {rows.map(row => <th scope="col" key={row.group}>{row.group}
          {comparison && <small>{row.attempts ? `${number.format(row.attempts)} classified` : '—'}</small>}
        </th>)}
      </tr></thead>
      <tbody>{items.length === 0 && <tr><td colSpan={rows.length + 1}>No recorded failure items in this selection.</td></tr>}
      {items.map(item => <tr key={item.key}>
        <th scope="row" title={item.label}>{comparison
          ? <button type="button" className={styles.codeChoice} aria-pressed={focus?.key === item.key && !focus.group}
            onClick={() => onSelect(item.key)}>{item.label}</button> : item.label}</th>
        {rows.map(row => {
          const cell = row.cells.get(item.key);
          const label = `${row.group} · ${item.label}`;
          if (!cell?.attempts) return <td key={row.group} className={styles.noRecords} title={`${label} · No classified records`}>
            <span aria-label="No classified records">—</span>
          </td>;
          const level = Math.ceil(value(cell) / maximum * 4);
          const ratio = rate(cell.failures, cell.attempts, codePercent);
          const tooltip = `${label}${comparison ? ` · ${ratio}` : ''} · ${number.format(cell.failures)} of ${number.format(cell.attempts)} classified`;
          return <td key={row.group}>
            <button type="button" className={styles.heatCell} data-level={level} title={tooltip} aria-label={tooltip}
              aria-pressed={focus?.key === item.key && focus?.group === row.group}
              onClick={() => onSelect(item.key, row.group)}>{comparison
                ? <><strong>{ratio}</strong>
                  <small>{number.format(cell.failures)} / {number.format(cell.attempts)}</small></>
                : number.format(cell.failures)}</button>
          </td>;
        })}
      </tr>)}</tbody>
    </table>
  </div>;
}

function GroupCoverage({ points, week, groups, axis }) {
  return <DataTable headers={[axis === 'station' ? 'Station' : 'Facility', week + ' classified', week + ' failures', 'Eight-week classified',
    'Eight-week failures', 'Eight-week failure rate']} rows={groups.map(group => {
    const matching = points.filter(point => point[axis] === group);
    const current = matching.find(point => point.weekId === week);
    const totals = matching.reduce((sum, point) => ({
      attempts: sum.attempts + point.attempts,
      failures: sum.failures + point.failures,
    }), { attempts: 0, failures: 0 });
    return [
      group, current ? number.format(current.attempts) : 'No records',
      current ? number.format(current.failures) : '—',
      matching.length ? number.format(totals.attempts) : '—',
      matching.length ? number.format(totals.failures) : '—',
      rate(totals.failures, totals.attempts),
    ];
  })}/>;
}

function FailureTrend({ weekIds, points, groups, allGroups, axis, title }) {
  const element = useRef(null);
  useEffect(() => {
    const chart = init(element.current);
    const byWeekAndGroup = new Map(points.map(point => [point.weekId + '/' + point[axis], point]));
    chart.setOption({
      animation: false,
      grid: { left: 64, right: 24, top: 42, bottom: 30 },
      legend: { top: 0 },
      tooltip: { trigger: 'axis', renderMode: 'richText', formatter: entries => {
        const week = weekIds[entries[0]?.dataIndex];
        if (!week) return '';
        return [week, ...groups.map(code => {
          const point = byWeekAndGroup.get(week + '/' + code);
          return point?.attempts
            ? `${code}  ${rate(point.failures, point.attempts)}  (${number.format(point.failures)}/${number.format(point.attempts)})`
            : `${code}  No classified records`;
        })].join('\n');
      } },
      xAxis: { type: 'category', data: weekIds.map(week => week.split('-')[1]) },
      yAxis: { type: 'value', min: 0, axisLabel: { formatter: value => axisPercent.format(value) } },
      series: groups.map(code => ({
        name: code, type: 'line', symbolSize: 6, connectNulls: false,
        lineStyle: { width: 2, color: colors[allGroups.indexOf(code)] },
        itemStyle: { color: colors[allGroups.indexOf(code)] },
        data: weekIds.map(week => {
          const point = byWeekAndGroup.get(week + '/' + code);
          return point?.attempts ? point.failures / point.attempts : null;
        }),
      })),
    });
    const observer = new ResizeObserver(() => chart.resize());
    observer.observe(element.current);
    return () => {
      observer.disconnect();
      chart.dispose();
    };
  }, [weekIds, points, groups, allGroups, axis]);
  return <div ref={element} className={styles.chart} role="img" aria-label={`${title} by ${axis} across the Yield reporting weeks`}/>;
}

export function G548FailureAnalysis({ accountId, week, facilities, stations, defaultSource = 'test' }) {
  const { hash } = useLocation();
  const panel = useRef(null);
  useEffect(() => {
    if (hash === '#failure-analysis') panel.current?.scrollIntoView({ block: 'start' });
  }, [hash]);
  const [chosenSource, setSource] = useState('');
  const source = chosenSource || defaultSource;
  const [stage, setStage] = useState('final');
  const [view, setView] = useState('overview');
  const [facility, setFacility] = useState('');
  const [station, setStation] = useState('');
  const [program, setProgram] = useState('');
  const [testCase, setTestCase] = useState('');
  const [groupBy, setGroupBy] = useState('test');
  const [selection, setSelection] = useState(null);
  const [searchInput, setSearchInput] = useState('');
  const [search, setSearch] = useState('');
  const [testLinked, setTestLinked] = useState(false);
  const [page, setPage] = useState(1);
  const isYield = source === 'nvpt';
  const isTest = source === 'test';
  const isMle = source === 'mle';
  const isParsed = isTest || isMle || source === 'mods';
  const comparison = view !== 'overview';
  const axis = view === 'station' ? 'station' : 'facility';
  const activeFacility = view === 'facility' ? '' : view === 'station' ? facility || 'FXG' : facility;
  const activeStation = view === 'station' ? '' : view === 'facility' ? station || 'IST' : station;
  const grouping = isTest && !comparison ? groupBy : 'code';
  const focus = selection?.week === week ? selection : null;
  const setFocus = useCallback((key = '', group = '') => {
    setSelection(key ? { week, key, group } : null);
    setPage(1);
  }, [week]);
  const changeView = next => {
    if (next === view) return;
    setView(next);
    setFocus(next !== 'overview' && focus?.key.startsWith('code:') ? focus.key : '');
  };
  const metric = isYield ? stage : 'failures';
  const title = isYield ? rates[stage] : isTest ? 'Test-case failure rate' : isMle ? 'Parsed MLE failure rate'
    : isParsed ? 'Parsed MODS failure rate' : 'SFC station failure rate';
  const scope = ['g548-weekly-failure-analysis', accountId, week, source, stage, activeFacility, activeStation,
    program, testCase, grouping, axis];
  const query = useQuery({
    queryKey: [...scope, focus?.key ?? '', focus?.group ?? '', search, testLinked, page],
    queryFn: () => api('/api/products/G548/weekly/failure-analysis?' +
      new URLSearchParams({ week, source, stage, facility: activeFacility, station: activeStation, program, test_case: testCase,
        group_by: grouping, compare_by: axis, focus: focus?.key ?? '',
        focus_facility: axis === 'facility' ? focus?.group ?? '' : '', focus_station: axis === 'station' ? focus?.group ?? '' : '',
        search, test_linked: isParsed && !isTest && testLinked, page })),
    placeholderData: (previous, previousQuery) => scope.every((value, index) => previousQuery?.queryKey[index] === value)
      ? previous : undefined,
    enabled: Boolean(week),
    staleTime: 60_000,
  });
  const data = query.data;
  const windowLabel = data && `${data.weekIds[0]}–${data.weekIds.at(-1)} · UTC`;
  const items = data?.pareto.items.filter(item => item.key) ?? [];
  const selectedCode = focus?.key.startsWith('code:') ? focus.key.slice(5) : undefined;
  const selectedItem = selectedCode === undefined ? items.find(item => item.key === focus?.key)
    : { key: focus.key, label: selectedCode || 'Uncoded' };
  const matrixItems = comparison && selectedItem ? [selectedItem] : items;
  const codeOptions = new Set(data?.errorCodes ?? []);
  if (selectedCode !== undefined) codeOptions.add(selectedCode);
  const trendGroup = focus?.group || (axis === 'facility' ? activeFacility : activeStation);
  const allTrendGroups = axis === 'station' ? stations : facilities;
  const trendGroups = useMemo(() => trendGroup ? [trendGroup] : allTrendGroups, [trendGroup, allTrendGroups]);
  const trendTitle = selectedCode !== undefined ? 'Error code rate' : title;
  const denominator = isYield ? 'valid NVPT inputs' : isTest ? 'parsed test cases with a recorded Rc'
    : isParsed ? 'records with a P or F bin result' : 'PASS and FAIL attempts';
  const rateBasis = `${selectedCode !== undefined ? 'Occurrences of the selected code' : 'Failed results'} divided by ${denominator}`;
  const countHeaders = isYield ? ['First failures', 'Adjusted failures', 'Final failures']
    : isTest ? ['Failed cases'] : isParsed ? ['Failed records'] : ['Failed attempts'];

  return <section id="failure-analysis" ref={panel} className={styles.panel} aria-label="Failure analysis">
    <header className={styles.header}>
      <div>
        <h2>Failure analysis</h2>
        {data && <p className={styles.window}>{windowLabel}</p>}
        {isTest && data?.coverage?.last_at && <p className={styles.window}>
          Parsed test coverage through {data.coverage.last_at.slice(0, 16).replace('T', ' ')} UTC
        </p>}
      </div>
    </header>
    <div className={styles.toolbar}>
      <div className={styles.views} role="group" aria-label="Failure comparison view">
        {Object.entries(views).map(([key, label]) => <button key={key} type="button" aria-pressed={view === key}
          onClick={() => changeView(key)}>{label}</button>)}
      </div>
      <div className={styles.filters}>
        <label>Source <select value={source} onChange={event => {
          setSource(event.target.value);
          setProgram('');
          setTestCase('');
          setTestLinked(false);
          setFocus();
        }}>
          <option value="test">Parsed MLE test cases</option>
          <option value="mle">Parsed MLE results</option>
          <option value="mods">MODS parser results</option>
          <option value="nvpt">NVPT production yield</option>
          <option value="sfc">SFC station attempts</option>
        </select></label>
        {isYield && <label>Failure stage <select value={stage} onChange={event => {
          setStage(event.target.value);
          setFocus();
        }}>
          <option value="first">First</option>
          <option value="adjusted">Adjusted</option>
          <option value="final">Final</option>
        </select></label>}
        {view !== 'facility' && <label>Facility <select value={activeFacility} onChange={event => {
          setFacility(event.target.value);
          if (comparison) setFocus(focus?.key);
          else {
            setStation('');
            setProgram('');
            setTestCase('');
            setFocus();
          }
        }}>
          {!comparison && <option value="">All five facilities</option>}
          {facilities.map(code => <option key={code}>{code}</option>)}
        </select></label>}
        {view !== 'station' && <label>Station <select value={activeStation} onChange={event => {
          setStation(event.target.value);
          if (comparison) setFocus(focus?.key);
          else {
            setProgram('');
            setTestCase('');
            setFocus();
          }
        }}>
          {!comparison && <option value="">All eight stations</option>}
          {stations.map(name => <option key={name}>{name}</option>)}
        </select></label>}
        {isParsed && <label>Test program <select value={program} onChange={event => {
          setProgram(event.target.value);
          setTestCase('');
          setFocus(comparison ? focus?.key : '');
        }}>
          <option value="">All programs</option>
          {[...new Set([...(data?.programs ?? []), program])].filter(Boolean).map(name => <option key={name}>{name}</option>)}
        </select></label>}
        {isTest && <label>Test case <select value={testCase} onChange={event => {
          setTestCase(event.target.value);
          setFocus(comparison ? focus?.key : '');
        }}>
          <option value="">All test cases</option>
          {[...new Set([...(data?.tests ?? []), testCase])].filter(Boolean).map(name => <option key={name}>{name}</option>)}
        </select></label>}
        {isTest && !comparison && <label>Group by <select value={groupBy} onChange={event => {
          setGroupBy(event.target.value);
          setFocus();
        }}><option value="test">Test case</option><option value="code">Error code</option></select></label>}
        {comparison && <label>Error code <select aria-label="Compare error code" value={focus?.key ?? ''}
          onChange={event => setFocus(event.target.value)}>
          <option value="">All error codes</option>
          {[...codeOptions].map(code => <option key={code} value={'code:' + code}>{code || 'Uncoded'}</option>)}
        </select></label>}
      </div>
    </div>
    {query.isPending && <Status>Loading failure analysis…</Status>}
    {query.isError && <Status error>{query.error.message}</Status>}
    {data && !data.available && <Status>{data.unavailableReason || 'Failure data is unavailable for this report.'}</Status>}
    {data?.available && <>
      <div className={styles.overviewCharts} data-view={view}>
        <section className={styles.analysisBlock} aria-label="Failure Pareto">
          <div className={styles.header}>
            <div><h3>Failure Pareto</h3>
              {items.length > 0 && <p className={styles.window}>{number.format(data.pareto.totalFailures)} recorded failures</p>}
            </div>
            {!comparison && items.length > 0 && <div className={styles.filters}>
              <label>Focus failure item <select value={focus?.key ?? ''} onChange={event => setFocus(event.target.value)}>
                <option value="">All failure items</option>
                {items.map(item => <option key={item.key} value={item.key}>{item.label} ({number.format(item.failures)})</option>)}
              </select></label>
            </div>}
          </div>
          {items.length > 0
            ? <FailurePareto items={data.pareto.items} selectedKey={focus?.key} onSelect={setFocus} byCode={grouping === 'code'}/>
            : <Status>{data.points.some(point => point.attempts) ? 'No recorded failures in the classified records.'
              : 'No classified records for this selection.'}</Status>}
        </section>
        <section className={styles.analysisBlock} aria-label={comparison ? 'Error code comparison' : 'Failure concentration heatmap'}>
          <div className={styles.header}><h3>{comparison
            ? `Error code comparison · ${activeStation || activeFacility}` : 'Failure concentration heatmap'}</h3>
            {matrixItems.length > 0 && <span className={styles.window}>
              {comparison ? 'Code rate · Failures / classified · — No classified records' : 'Failure count · — No classified records'}
            </span>}
          </div>
          <FailureHeatmap items={matrixItems} matrix={data.heatmap} focus={focus} onSelect={setFocus} axis={axis} comparison={comparison}/>
        </section>
      </div>
      <section className={styles.analysisBlock} aria-label="Weekly failure trend" aria-busy={query.isPlaceholderData}>
        <div className={styles.header}>
          <div><h3>Weekly failure trend</h3><p className={styles.window} title={rateBasis}>{trendTitle}</p></div>
          {focus && <div className={styles.focus}>
            <span title={selectedItem?.label}>{[focus.group, selectedItem?.label].filter(Boolean).join(' · ')}</span>
            <button type="button" onClick={() => setFocus()}>Clear selection</button>
          </div>}
        </div>
        {query.isPlaceholderData ? <Status>Loading selected failure records…</Status> : <>
          {data.points.length > 0
            ? <FailureTrend weekIds={data.weekIds} points={data.points} groups={trendGroups} allGroups={allTrendGroups}
              axis={axis} title={trendTitle}/>
            : <Status>No records for this selection.</Status>}
          {data.points.length > 0 && !data.points.some(point => point.weekId === week) &&
            <Status>No {isYield ? 'NVPT' : isTest ? 'parsed test-case' : isMle ? 'parsed MLE' : isParsed ? 'parsed MODS' : 'SFC'} records for {week} in this selection.</Status>}
          <GroupCoverage points={data.points} week={week} groups={trendGroups} axis={axis}/>
          {data.points.length > 0 && <details className={styles.rateCounts}>
            <summary>View weekly failure counts</summary>
            <DataTable headers={['Week', axis === 'station' ? 'Station' : 'Facility', isYield ? 'Inputs' : isTest ? 'Classified cases' : isParsed ? 'Classified records' : 'Attempts',
              ...(isParsed ? ['Unclassified'] : []), 'Failures', 'Failure rate']}
              rows={data.points.map(point => [
                point.weekId, point[axis], number.format(point.attempts),
                ...(isParsed ? [number.format(point.unclassified)] : []), number.format(point.failures), rate(point.failures, point.attempts),
              ])}/>
          </details>}
        </>}
      </section>
      <section className={styles.analysisBlock} aria-label="Failure evidence" aria-busy={query.isPlaceholderData}>
        <div className={styles.header}>
          <div><h3>Failure evidence</h3>
            {data.sourceTable && <p className={styles.window}>{data.sourceTable}</p>}
          </div>
          <form className={styles.filters} onSubmit={event => {
            event.preventDefault();
            setSearch(searchInput.trim());
            setPage(1);
          }}>
            {isParsed && !isTest && <label><input type="checkbox" checked={testLinked} onChange={event => {
              setTestLinked(event.target.checked);
              setPage(1);
            }}/> Reported test number only</label>}
            <label>Error code <input type="search" value={searchInput} maxLength={160}
              onChange={event => setSearchInput(event.target.value)} placeholder="Find code, test, or program"/></label>
            <button type="submit">Search</button>
          </form>
        </div>
        {!query.isPlaceholderData && <>
          <div className={styles.codes}>
            <DataTable headers={['Facility', 'Station', ...(isParsed ? ['Part number / SKU', 'Test program'] : []), 'Error code',
              ...(isTest ? ['Test number', 'Test case'] : isParsed ? ['Final test number', 'Last test suite'] : []), 'Description',
              ...(isParsed ? ['Latest source run (UTC)'] : []), ...countHeaders, 'Rate contribution', ...(isTest ? ['Source evidence'] : [])]}
              empty="No matching failure records."
              rows={data.errors.map(row => [
                row.facility, row.station,
                ...(isParsed ? [row.partNumber || '—', <>{row.program || '—'}{row.flow && <small className={styles.flow}>{row.flow}</small>}</>] : []),
                row.code || 'Uncoded',
                ...(isParsed ? [row.testNumber || '—', (isTest ? row.testName : row.testSuite) || '—'] : []),
                row.description ? <span className={styles.description} title={row.description}>{row.description}</span> : '—',
                ...(isParsed ? [utcTimestamp(row.latestFailureUs)] : []),
                ...(isYield ? [row.first, row.adjusted, row.final] : [row.failures]).map(value => number.format(value)),
                rate(row[metric], row.attempts),
                ...(isTest ? [row.evidence ? <Link to={'/products/G548/runs/' + row.evidence.runUid + '?' +
                  new URLSearchParams({ test: row.evidence.testUid, from: 'failure', week })}>Open test evidence</Link> : '—'] : []),
              ])}/>
          </div>
          {data.errorCount > 0 && <nav className={styles.pages} aria-label="Error code pages">
            <span>{number.format(data.errorCount)} station-code groups · Page {data.page} of {data.pageCount}</span>
            <button type="button" disabled={data.page <= 1} onClick={() => setPage(data.page - 1)}>Previous</button>
            <button type="button" disabled={data.page >= data.pageCount} onClick={() => setPage(data.page + 1)}>Next</button>
          </nav>}
        </>}
      </section>
    </>}
  </section>;
}
