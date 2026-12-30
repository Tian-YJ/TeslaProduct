import { useQuery, useQueryClient } from '@tanstack/react-query';
import { BarChart, BoxplotChart, CustomChart, LineChart } from 'echarts/charts';
import {
  AriaComponent, GridComponent, LegendComponent, MarkLineComponent, MarkPointComponent,
  TitleComponent, TooltipComponent,
} from 'echarts/components';
import { format as chartFormat, getInstanceByDom, init, use } from 'echarts/core';
import { LabelLayout } from 'echarts/features';
import { CanvasRenderer } from 'echarts/renderers';
import { useEffect, useId, useMemo, useRef, useState } from 'react';
import { Link, useSearchParams } from 'react-router-dom';
import { DataTable } from '../../../../common/components/DataTable/index.js';
import { Status } from '../../../../common/components/Status/index.js';
import { api } from '../../../../common/lib/api.js';
import { productReportPath } from '../../../../router/productRoutes.js';
import { G548FailureAnalysis } from '../FailureAnalysis/index.js';
import { currentReportingWeek, ReportingWeekPicker } from './ReportingWeekPicker/index.js';
import styles from './style.module.css';

use([
  BarChart, BoxplotChart, CustomChart, LineChart, AriaComponent, GridComponent, LegendComponent,
  MarkLineComponent, MarkPointComponent, TitleComponent, TooltipComponent, CanvasRenderer, LabelLayout,
]);

const quartileLabels = ['Minimum', 'Q1', 'Median', 'Q3', 'Maximum'];
const comparisonTitle = 'Two-week comparison';
const boxPlotDescription = 'Box: Q1–Q3 with median. Whiskers: observed minimum and maximum.';
const number = new Intl.NumberFormat('en-US');
const degrees = new Intl.NumberFormat('en-US', { maximumFractionDigits: 2 });
const chartText = '#26343d';
const chartGrid = '#75818b';
const chartGridLine = { show: true, lineStyle: { color: chartGrid, width: 1.25 } };
const nvlink = {
  key: 'nvlink',
  name: 'NVLink',
  label: 'Raw total bit error rate',
  axisTitle: 'Raw total BER',
  color: '#285a99',
  format: value => value === 0 ? '0' : value.toExponential(2),
};
const nvlinkBreach = {
  name: 'NVLink lane BER by facility',
  label: 'Lane BER in NVLink threshold breach logs',
  axisTitle: 'Lane BER',
  color: '#285a99',
  format: value => value.toExponential(6),
  axisFormat: value => value.toExponential(2),
};
const thermal = {
  key: 'thermal',
  name: 'Thermal',
  label: 'GPU average final temperature (°C)',
  axisTitle: '°C',
  color: '#426600',
  format: value => degrees.format(value),
};

async function copyChartImage(dataUrl) {
  if (navigator.clipboard?.write && typeof ClipboardItem !== 'undefined') {
    const bytes = Uint8Array.from(atob(dataUrl.split(',')[1]), character => character.charCodeAt(0));
    const png = new Blob([bytes], { type: 'image/png' });
    try {
      await navigator.clipboard.write([new ClipboardItem({ 'image/png': png })]);
      return;
    } catch {
      // Some browser sessions grant access only to selection-based copying.
    }
  }

  const selection = window.getSelection();
  if (!selection) throw new Error('Could not select the chart image.');
  const ranges = Array.from({ length: selection.rangeCount }, (_, index) => selection.getRangeAt(index));
  const image = document.createElement('img');
  image.src = dataUrl;
  image.alt = '';
  const container = document.createElement('div');
  container.className = styles.clipboardImage;
  container.append(image);
  document.body.append(container);
  try {
    await image.decode();
    const range = document.createRange();
    range.selectNode(image);
    selection.removeAllRanges();
    selection.addRange(range);
    if (!document.execCommand('copy')) throw new Error('Could not copy the chart image.');
  } finally {
    selection.removeAllRanges();
    ranges.forEach(range => selection.addRange(range));
    container.remove();
  }
}

function CopyImageButton({ label, makeImage, setActionStatus, disabled }) {
  const [status, setStatus] = useState('idle');
  const copied = status === 'copied';

  useEffect(() => {
    if (!copied) return;
    const timer = window.setTimeout(() => setStatus('idle'), 2000);
    return () => window.clearTimeout(timer);
  }, [copied]);

  async function copy() {
    if (status === 'copying') return;
    setStatus('copying');
    setActionStatus('');
    try {
      await copyChartImage(makeImage());
      setStatus('copied');
    } catch {
      setStatus('idle');
      setActionStatus('Could not copy image');
    }
  }

  return <>
    <button type="button" className={styles.copyImageButton} aria-label={label}
      disabled={disabled} onClick={copy}>{copied ? 'Copied' : 'Copy image'}</button>
    <span className={styles.copyAnnouncement} role="status">{copied ? 'Image copied' : ''}</span>
  </>;
}

const emptyBox = ['-', '-', '-', '-', '-'];

function downloadBoxPlotCsv(filename, headers, rows) {
  function cell(value) {
    if (typeof value === 'number') return String(value);
    const text = String(value);
    // Treat source labels as text when a spreadsheet opens the file.
    const safe = /^(?:\s*[=+\-@＝＋－＠]|[\t\r\n])/.test(text) ? "'" + text : text;
    return '"' + safe.replaceAll('"', '""') + '"';
  }
  const csv = [headers, ...rows].map(row => row.map(cell).join(',')).join('\r\n') + '\r\n';
  const url = URL.createObjectURL(new Blob([csv], { type: 'text/csv;charset=utf-8' }));
  const link = document.createElement('a');
  link.href = url;
  link.download = filename;
  document.body.append(link);
  try {
    link.click();
  } finally {
    link.remove();
    window.setTimeout(() => URL.revokeObjectURL(url), 1000);
  }
}

function measurementSummary(rows) {
  const count = rows.reduce((total, row) => total + row.samples, 0);
  return number.format(count) + ' measurements · ' + rows.length + ' facilities';
}

function groupSummary(group) {
  if (group.rows.length > 0) return measurementSummary(group.rows);
  return group.verified ? 'Missing' : 'Unavailable';
}

function describedChartImage(chart, title, metric, groups, footer = boxPlotDescription) {
  const pixelRatio = 2;
  const plot = chart.renderToCanvas({ pixelRatio, backgroundColor: '#fff' });
  const canvas = document.createElement('canvas');
  const rowHeight = 27;
  const headerHeight = 75 + groups.length * rowHeight;
  const footerHeight = 34;
  canvas.width = Math.max(plot.width, 520 * pixelRatio);
  canvas.height = plot.height + (headerHeight + footerHeight) * pixelRatio;
  const context = canvas.getContext('2d');
  context.scale(pixelRatio, pixelRatio);
  const width = canvas.width / pixelRatio;
  context.fillStyle = '#fff';
  context.fillRect(0, 0, width, canvas.height / pixelRatio);

  context.fillStyle = '#17212e';
  context.font = '600 18px system-ui';
  context.fillText(title, 20, 30);
  context.fillStyle = '#526174';
  context.font = '14px system-ui';
  context.fillText(metric.label, 20, 53);

  const weekFont = '600 14px system-ui';
  context.font = weekFont;
  const weekWidth = Math.max(...groups.map(group => context.measureText(group.name).width));
  groups.forEach((group, index) => {
    const y = 82 + index * rowHeight;
    context.fillStyle = group.color;
    context.fillRect(20, y - 9, 9, 9);
    context.fillStyle = '#17212e';
    context.font = weekFont;
    context.fillText(group.name, 38, y);
    context.fillStyle = '#526174';
    context.font = '14px system-ui';
    context.fillText(groupSummary(group), 50 + weekWidth, y);
  });

  context.drawImage(plot, (canvas.width - plot.width) / (2 * pixelRatio), headerHeight,
    plot.width / pixelRatio, plot.height / pixelRatio);
  context.fillStyle = '#526174';
  context.font = '13px system-ui';
  context.fillText(footer, 20, headerHeight + plot.height / pixelRatio + 20);
  return canvas.toDataURL('image/png');
}

const facilityWeekRowHeight = 148;
const percentOfHeight = (pixels, height) => (100 * pixels / height) + '%';

function interpolateBerScale(value, domain, range) {
  if (value <= domain[0]) return range[0];
  if (value >= domain[3]) return range[3];
  const segment = value < domain[1] ? 0 : value > domain[2] ? 2 : 1;
  const fraction = (value - domain[segment]) / (domain[segment + 1] - domain[segment]);
  return range[segment] + fraction * (range[segment + 1] - range[segment]);
}

function facilityWeekBoxPlotOptions({ facilities, groups, metric, logarithmic, referenceLine, chartLabel, focusOnBoxes }) {
  const readings = groups.map(group => new Map(group.rows.map(row => [row.facility, row])));
  const weekLabels = groups.map(group => group.name);
  const rows = groups.flatMap(group => group.rows);
  const min = Math.min(referenceLine.value, ...rows.map(row => row.values[0])) * 0.9;
  const max = Math.max(referenceLine.value, ...rows.map(row => row.values[4])) * 1.1;

  const includesZero = logarithmic && min === 0;
  const firstDecade = includesZero ? Math.floor(Math.log10(Math.min(
    referenceLine.value, ...rows.flatMap(row => row.values.filter(value => value > 0))
  ))) : 0;
  const floor = 10 ** firstDecade;
  // Use a linear segment through zero and logarithmic spacing above the first positive decade.
  let plotValue = includesZero
    ? value => value <= floor ? value / floor : 1 + Math.log10(value) - firstDecade
    : value => value;
  let originalValue = includesZero
    ? value => value <= 1 ? value * floor : 10 ** (firstDecade + value - 1)
    : value => value;
  if (focusOnBoxes) {
    const lowBox = Math.min(referenceLine.value, ...rows.map(row => row.values[1]));
    const highBox = Math.max(referenceLine.value, ...rows.map(row => row.values[3]));
    const padding = Math.max((highBox - lowBox) * 0.1, referenceLine.value * 0.015);
    const low = Math.max(min, lowBox - padding);
    const high = Math.min(max, highBox + padding);
    const measured = [min, low, high, max];
    const focused = [0.025, low > min ? 0.175 : 0.025, high < max ? 0.825 : 0.975, 0.975];
    // Enlarge the box region while preserving the true minimum and maximum on the same axis.
    plotValue = value => interpolateBerScale(value, measured, focused);
    originalValue = value => interpolateBerScale(value, focused, measured);
  }
  const axisValueFormat = metric.axisFormat ?? metric.format;
  const chartHeight = facilities.length * facilityWeekRowHeight + 32;
  const grid = facilities.map((_, index) => ({
    left: 72, right: 110,
    top: percentOfHeight(31 + index * facilityWeekRowHeight, chartHeight),
    height: percentOfHeight(103, chartHeight),
  }));
  const xAxis = facilities.map((_, gridIndex) => {
    const last = gridIndex === facilities.length - 1;
    return {
      gridIndex, type: 'category', data: weekLabels,
      name: last ? 'Week' : '', nameLocation: 'middle', nameGap: 28,
      axisLabel: { show: last, interval: 0 }, axisTick: { show: last, alignWithLabel: true },
      splitLine: { show: false },
    };
  });
  const yAxis = facilities.flatMap((facility, gridIndex) => [
    {
      gridIndex, type: logarithmic && !includesZero ? 'log' : 'value',
      min: focusOnBoxes ? 0 : plotValue(min), max: focusOnBoxes ? 1 : plotValue(max), splitNumber: 3,
      ...(includesZero && { interval: Math.max(1, Math.ceil(plotValue(max) / 8)) }),
      ...(focusOnBoxes && { interval: 0.25 }),
      name: gridIndex === 0
        ? metric.axisTitle + (focusOnBoxes ? ' (focused scale)' : logarithmic ? ' (log scale)' : '') : '',
      nameGap: 9,
      axisLabel: {
        showMinLabel: !focusOnBoxes, showMaxLabel: !includesZero && !focusOnBoxes,
        formatter: value => value === 0 ? '0' : axisValueFormat(originalValue(value)),
      },
      splitLine: { show: false },
    },
    {
      gridIndex, type: 'value', position: 'right', min: 0, max: 1,
      name: facility, nameLocation: 'middle', nameRotate: 0, nameGap: 12,
      nameTextStyle: { align: 'left', color: '#17212e', fontWeight: 700 },
      axisLabel: { show: false }, axisLine: { show: false },
      axisTick: { show: false }, splitLine: { show: false },
    },
  ]);

  return {
    animation: false,
    aria: { enabled: true, label: { description: chartLabel } },
    grid, xAxis, yAxis,
    tooltip: {
      trigger: 'item', renderMode: 'richText', confine: true,
      formatter: ({ seriesName: facility, dataIndex: weekIndex }) => {
        const row = readings[weekIndex]?.get(facility);
        if (!row) return '';
        return [
          weekLabels[weekIndex] + ' · ' + facility,
          'Samples: ' + number.format(row.samples),
          ...quartileLabels.map((label, index) => (index === 2 ? 'Median (P50)' : label) + ': ' + metric.format(row.values[index])),
        ].join('\n');
      },
    },
    series: facilities.map((facility, index) => ({
      type: 'boxplot', name: facility, layout: 'vertical', xAxisIndex: index, yAxisIndex: index * 2,
      boxWidth: [12, 36], clip: true,
      itemStyle: { color: groups[0].fill, borderColor: groups[0].color, borderWidth: 2 },
      data: readings.map(week => week.get(facility)?.values.map(plotValue) ?? emptyBox),
      markLine: {
        silent: true, symbol: 'none', precision: 14,
        lineStyle: { color: '#b4232b', width: 2, type: 'dashed' },
        label: {
          show: index === 0, formatter: referenceLine.name, position: 'insideEndTop', color: '#b4232b',
        },
        data: [{ yAxis: plotValue(referenceLine.value) }],
      },
    })),
  };
}

function BoxPlotFigure({
  groups, metric, period, facilitiesOnX, comparison = false, weekId, title, logarithmic = false,
  emptyLabel, headerControls, fileTag, referenceLine, weeksOnX = false, focusOnBoxes = false, children,
}) {
  const element = useRef(null);
  const [actionStatus, setActionStatus] = useState('');
  const facilities = useMemo(() => [...new Set(
    groups.flatMap(group => group.rows.map(row => row.facility))
  )].sort(), [groups]);

  const comparisonLabel = weeksOnX ? ' four-week' : comparison ? ' two-week' : '';
  const chartLabel = metric.label + comparisonLabel + ' box plot by facility';

  useEffect(() => {
    if (!element.current) return;
    const chart = init(element.current);
    const rowsByFacility = groups.map(group => new Map(group.rows.map(row => [row.facility, row])));
    const top = comparison ? 56 : 26;
    const categoryAxis = {
      type: 'category',
      data: facilities,
      ...(facilitiesOnX
        ? { name: 'Facility', nameLocation: 'middle', nameGap: 28, axisLabel: { interval: 0 } }
        : { inverse: true }),
    };
    const valueAxis = {
      type: logarithmic ? 'log' : 'value',
      scale: true,
      axisLabel: { formatter: metric.axisFormat ?? metric.format },
      ...(facilitiesOnX ? { name: metric.axisTitle, nameGap: 12 } : {}),
    };
    const options = weeksOnX ? facilityWeekBoxPlotOptions({
      facilities, groups, metric, logarithmic, referenceLine, chartLabel, focusOnBoxes,
    }) : {
      aria: { enabled: true },
      textStyle: { fontFamily: 'system-ui' },
      legend: comparison ? { top: 4, selectedMode: false } : undefined,
      tooltip: {
        trigger: 'item',
        renderMode: 'richText',
        formatter: ({ dataIndex, seriesIndex, seriesName }) => {
          const row = rowsByFacility[seriesIndex].get(facilities[dataIndex]);
          if (!row) return '';
          return [
            ...(comparison ? [seriesName] : []),
            row.facility,
            'Samples: ' + number.format(row.samples),
            ...quartileLabels.map((label, index) => label + ': ' + metric.format(row.values[index])),
          ].join('\n');
        },
      },
      grid: facilitiesOnX
        ? { left: 54, right: 18, top, bottom: 52 }
        : { left: 70, right: 22, top: comparison ? top : 12, bottom: 32 },
      xAxis: facilitiesOnX ? categoryAxis : valueAxis,
      yAxis: facilitiesOnX ? valueAxis : categoryAxis,
      series: groups.map(group => ({
        type: 'boxplot',
        name: group.name,
        layout: facilitiesOnX ? 'vertical' : 'horizontal',
        boxWidth: [10, 24],
        itemStyle: { color: group.fill, borderColor: group.color, borderWidth: 2 },
        data: facilities.map(facility => rowsByFacility[index].get(facility)?.values ?? emptyBox),
      })),
    };
    chart.setOption(options);
    const observer = new ResizeObserver(() => chart.resize());
    observer.observe(element.current);
    return () => { observer.disconnect(); chart.dispose(); };
  }, [facilities, groups, metric, facilitiesOnX, comparison, logarithmic, referenceLine, weeksOnX, chartLabel, focusOnBoxes]);

  const chartSize = weeksOnX
    ? { height: `calc(${facilities.length} * var(--weekly-nvlink-row-height, 148px) + 32px)`, minWidth: 500 }
    : {
      ...(period === 'weekly' && { height: 'clamp(260px, calc(26svh + 3vw), 460px)' }),
      ...(facilitiesOnX
        ? { minHeight: comparison ? 300 : 260, minWidth: facilities.length * (comparison ? 88 : 64) + 76 }
        : { minHeight: Math.max(comparison ? 250 : 180, (comparison ? 54 : 42) * facilities.length + 55) }),
    };
  const valueHeaders = [...(comparison ? ['Week'] : []), 'Facility', 'Samples', ...quartileLabels];
  const valueRows = groups.flatMap(group => group.rows.map(row => [
    ...(comparison ? [group.name] : []), row.facility, row.samples, ...row.values,
  ]));
  const sampleColumn = comparison ? 2 : 1;
  const tableRows = valueRows.map(row => [
    ...row.slice(0, sampleColumn), number.format(row[sampleColumn]),
    ...row.slice(sampleColumn + 1).map(metric.format),
  ]);

  function exportComparison() {
    const filename = ['G548', metric.name, weekId, fileTag, 'comparison'].filter(Boolean).join('_').replace(/\s+/g, '_');
    try {
      downloadBoxPlotCsv(filename + '.csv', valueHeaders, valueRows);
      setActionStatus('CSV download started');
    } catch {
      setActionStatus('Could not export CSV');
    }
  }

  function makeImage() {
    const chart = getInstanceByDom(element.current);
    const viewTitle = weeksOnX ? 'Four-week comparison' : comparison ? comparisonTitle : { daily: 'Daily', weekly: 'Weekly', monthly: 'Monthly', quarterly: 'Quarterly' }[period];
    const imageTitle = 'G548 · ' + metric.name + ' · ' + viewTitle;
    const scaleLabel = logarithmic ? ' · Log scale' : focusOnBoxes ? ' · Focused scale' : '';
    return describedChartImage(chart, imageTitle, { label: metric.label + scaleLabel }, groups);
  }

  return <>
    <div className={styles.chartHeader}>
      {title || comparison ? <h4>{title ?? comparisonTitle}</h4> : <h3>{metric.name}</h3>}
      {(headerControls || facilities.length > 0) && <div className={styles.chartActions}>
        {headerControls}
        {facilities.length > 0 && comparison && period === 'weekly' && <button type="button" className={styles.copyButton}
          aria-label={'Export ' + metric.name + ' comparison box plot values as CSV'}
          onClick={exportComparison}>Export CSV</button>}
        {facilities.length > 0 && <CopyImageButton
          label={'Copy ' + metric.name + comparisonLabel + ' box plot image'}
          makeImage={makeImage} setActionStatus={setActionStatus}/>}
      </div>}
      {facilities.length === 0 && emptyLabel && <span className={emptyLabel === 'Missing' ? styles.missingBadge : styles.muted}>
        {emptyLabel}
      </span>}
    </div>
    {actionStatus && <span className={styles.copyStatus} role="status">{actionStatus}</span>}
    {children}
    {facilities.length > 0 && <>
      <div className={facilitiesOnX || weeksOnX ? styles.chartScroll : undefined}>
        <div ref={element} role="img" aria-label={chartLabel}
          className={styles.chart} style={chartSize}/>
      </div>
      <details className={styles.values}>
        <summary>{comparison ? 'View comparison box plot values' : 'View box plot values'}</summary>
        <DataTable headers={valueHeaders} rows={tableRows}/>
      </details>
    </>}
  </>;
}

function FacilityBoxPlot({ rows, metric, period, canConfirmMissing, facilitiesOnX = false, week, businessDate, children }) {
  const periodLabel = period === 'daily' ? (businessDate ?? 'Daily') : (week?.weekLabel ?? 'Latest week');
  const single = [{ name: periodLabel, rows, color: metric.color, fill: '#eef3eb' }];
  const previous = week?.comparisonWeek;
  const compared = previous && [
    {
      name: previous.weekLabel ?? 'Previous week',
      rows: previous.rows.filter(row => row.metric === metric.key),
      color: '#285a99',
      fill: '#e6effb',
      verified: previous.mode !== 'unavailable' && previous.cacheStatus !== 'stale',
    },
    {
      name: week.weekLabel ?? 'Latest week',
      rows, color: '#426600', fill: '#eef3eb', verified: canConfirmMissing,
    },
  ];

  return <section className={styles.chartPanel} aria-label={metric.name + ' facility comparison'}>
    <BoxPlotFigure groups={single} metric={metric} period={period} facilitiesOnX={facilitiesOnX}
      emptyLabel={canConfirmMissing ? 'Missing' : 'Unavailable'}>
      <p className={styles.muted}>{metric.label}</p>
      {rows.length > 0
        ? <p className={styles.muted}>
            {period === 'weekly' ? periodLabel + ' · ' : ''}{measurementSummary(rows)}
          </p>
        : <Status>{canConfirmMissing
          ? 'No ' + metric.name + ' measurements for this ' + (period === 'daily' ? 'date.' : 'week.')
          : 'The latest measurements could not be verified.'}</Status>}
    </BoxPlotFigure>
    {compared?.some(group => group.rows.length > 0) && <section
      className={styles.weekComparison} aria-label={metric.name + ' two-week comparison'}>
      <BoxPlotFigure groups={compared} metric={metric} period={period} facilitiesOnX={facilitiesOnX} comparison weekId={week.weekId}>
        <dl className={styles.weekSummary}>{compared.map(group => <div key={group.name}>
          <dt>{group.name}</dt>
          <dd>{groupSummary(group)}</dd>
        </div>)}</dl>
      </BoxPlotFigure>
    </section>}
    {children}
  </section>;
}

const reportingFacilities = ['FXHC', 'FXG', 'WIN2', 'FXHT', 'WIDT'];
const weeklyThermalMetrics = [
  { field: 'gpu_offset_max', name: 'GPU Offset Max' },
  { field: 'gpu_avg_max', name: 'GPU Avg Max' },
  { field: 'mem_max', name: 'MEM Max' },
];
const facilityChartPalette = {
  FXHC: '#b4232b', FXG: '#c89200', WIN2: '#3466a3', FXHT: '#357a45', WIDT: '#7948a8',
};
const facilityChartLegend = reportingFacilities.map(facility => ({
  field: facility, name: facility, color: facilityChartPalette[facility],
}));
const thermalMinSamples = 30;
const thermalRowHeight = 200;
const thermalChartHeight = weeklyThermalMetrics.length * thermalRowHeight + 62;
const thermalChartLabel = 'Four-week Thermal violin and box plots by facility in degrees Celsius';
const thermalCaption = 'Temperature distribution (°C)';

function thermalTooltip(week, facility, sensor, row) {
  return [
    week + ' · ' + facility + ' · ' + sensor,
    'Samples: ' + number.format(row.samples),
    ...quartileLabels.map((name, index) => name + ': ' + degrees.format(row.values[index]) + ' °C'),
  ].join('\n');
}

function thermalDensity(row) {
  const [min, q1, , q3, max] = row.values;
  if (!row.histogram?.length || min === max) return [];
  // Estimate density from the measured one-degree counts with a minimum one-degree bandwidth.
  const bandwidth = Math.max(1, 0.9 * (q3 - q1) / 1.349 * row.samples ** -0.2);
  const points = Array.from({ length: 81 }, (_, index) => {
    const temperature = min + (max - min) * index / 80;
    const density = row.histogram.reduce((sum, [bin, count]) => {
      const distance = (temperature - bin - 0.5) / bandwidth;
      return sum + count * Math.exp(-0.5 * distance ** 2);
    }, 0);
    return [temperature, density];
  });
  const peak = Math.max(...points.map(([, density]) => density));
  return peak > 0 ? points.map(([temperature, density]) => [temperature, density / peak]) : [];
}

function drawThermalViolin(data, facilityIndex, color) {
  return ({ dataIndex }, api) => {
    const { value: [week, min, q1, median, q3, max], density } = data[dataIndex];
    const spacing = api.size([1, 0])[0] / reportingFacilities.length;
    const center = api.coord([week, median])[0] + (facilityIndex - (reportingFacilities.length - 1) / 2) * spacing;
    const halfViolin = Math.min(33, spacing * 0.46);
    const halfBox = Math.min(12, spacing * 0.22);
    const y = value => api.coord([week, value])[1];
    const stroke = { stroke: color, lineWidth: 1.4 };
    const whiskers = [
      { type: 'line', shape: { x1: center, x2: center, y1: y(min), y2: y(max) }, style: stroke },
      ...[min, max].map(temperature => ({
        type: 'line', shape: { x1: center - halfBox, x2: center + halfBox, y1: y(temperature), y2: y(temperature) },
        style: stroke,
      })),
    ];
    const box = {
      type: 'rect', shape: { x: center - halfBox, y: y(q3), width: halfBox * 2, height: Math.max(1, y(q1) - y(q3)) },
      style: { ...stroke, fill: '#fff' },
    };
    const medianLine = {
      type: 'line', shape: { x1: center - halfBox, x2: center + halfBox, y1: y(median), y2: y(median) },
      style: stroke,
    };
    const children = [...whiskers, box, medianLine];
    if (density.length) {
      const right = density.map(([temperature, width]) => [center + width * halfViolin, y(temperature)]);
      const left = [...density].reverse().map(([temperature, width]) => [center - width * halfViolin, y(temperature)]);
      children.unshift({
        type: 'polygon', shape: { points: [...right, ...left] }, style: { fill: color, opacity: 0.54 },
      });
    }
    return { type: 'group', children };
  };
}

export function thermalViolinOptions(weeks, readings, hiddenSites = [], width = 1100) {
  const fontSize = Math.max(12, Math.min(19, Math.round(width / 145) + 4));
  const axisText = { fontSize, color: chartText };
  const weekLabels = weeks.map(week => week.weekLabel);
  const panels = weeklyThermalMetrics.map(({ field, name }) => {
    const groups = reportingFacilities.map(facility => ({
      facility,
      rows: readings.map(week => {
        const row = hiddenSites.includes(facility) ? undefined : week.get(facility + '/' + field);
        return row?.samples >= thermalMinSamples ? row : undefined;
      }),
    }));
    const samples = groups.reduce((total, group) =>
      total + group.rows.reduce((count, row) => count + (row?.samples ?? 0), 0), 0);
    return { name, groups, samples };
  });
  const grid = panels.map((_, index) => ({
    left: 54 + fontSize * 2, right: fontSize + 8,
    top: percentOfHeight(31 + index * thermalRowHeight, thermalChartHeight),
    height: percentOfHeight(147, thermalChartHeight),
    show: true, borderColor: chartGrid, borderWidth: 1.5,
  }));
  const xAxis = panels.map((_, gridIndex) => ({
    gridIndex, type: 'category', data: weekLabels,
    name: gridIndex === panels.length - 1 ? 'Work week' : '',
    nameLocation: 'middle', nameGap: fontSize + 17, nameTextStyle: axisText,
    axisLabel: { ...axisText, interval: 0, fontWeight: 600 },
    axisTick: { alignWithLabel: true },
    splitArea: { show: true, areaStyle: { color: ['#cfd7de', '#fff'] } },
    splitLine: chartGridLine,
  }));
  const yAxis = panels.map(({ samples }, gridIndex) => ({
    gridIndex, type: 'value', scale: true, splitNumber: 4, boundaryGap: ['6%', '6%'],
    name: 'Temperature (°C)', nameLocation: 'middle', nameGap: 26 + fontSize * 2,
    nameTextStyle: axisText,
    axisLabel: { ...axisText, show: samples > 0, formatter: value => degrees.format(value) },
    axisTick: { show: samples > 0 },
    splitLine: { ...chartGridLine, show: samples > 0 },
  }));
  return {
    grid, xAxis, yAxis,
    textStyle: { fontFamily: 'system-ui', ...axisText },
    title: [
      ...panels.map(({ name, samples }, index) => ({
        text: name + '  (n=' + number.format(samples) + ')',
        left: 'center', top: percentOfHeight(7 + index * thermalRowHeight, thermalChartHeight),
        padding: 0, textStyle: { ...axisText, fontSize: fontSize + 2, fontWeight: 600 },
      })),
      { id: 'thermal-site-title', text: 'Site', show: false, left: 'center', bottom: 29, padding: 0,
        textStyle: { ...axisText, fontWeight: 500 } },
    ],
    legend: {
      show: false, left: 'center', bottom: 5, selectedMode: false, itemWidth: 18, itemHeight: 9, itemGap: 15,
      selected: Object.fromEntries(reportingFacilities.map(facility => [facility, !hiddenSites.includes(facility)])),
      data: facilityChartLegend.map(({ name, color }) => ({
        name, icon: 'rect', itemStyle: { color, borderWidth: 0 },
      })),
    },
    tooltip: {
      trigger: 'item', renderMode: 'richText', confine: true,
      formatter: ({ seriesName, data }) => thermalTooltip(weekLabels[data.value[0]], seriesName, data.sensor, data.reading),
    },
    series: panels.flatMap(({ name, groups }, index) => groups.map(({ facility, rows }, facilityIndex) => {
      const color = facilityChartPalette[facility];
      const data = rows.flatMap((row, week) => row ? [{
        value: [week, ...row.values], density: thermalDensity(row), sensor: name, reading: row,
      }] : []);
      return {
        type: 'custom', name: facility, xAxisIndex: index, yAxisIndex: index, clip: true,
        encode: { x: 0, y: [1, 5] },
        itemStyle: { color },
        data, renderItem: drawThermalViolin(data, facilityIndex, color),
      };
    })),
  };
}

export function thermalConclusion(readings, hiddenSites = []) {
  const visible = reportingFacilities.filter(facility => !hiddenSites.includes(facility));
  if (!visible.length) return 'Select a site in the legend to show a conclusion.';
  const rows = visible.map(facility => readings.get(facility + '/gpu_offset_max'))
    .filter(row => row?.samples >= thermalMinSamples)
    .sort((first, second) => first.values[2] - second.values[2]);
  if (rows.length === 0) {
    return 'No GPU Offset Max facility group reached the ' + thermalMinSamples + '-sample minimum for this week.';
  }

  const samples = rows.reduce((total, row) => total + row.samples, 0);
  const lowest = rows[0];
  const highest = rows.at(-1);
  const temperature = value => degrees.format(value) + ' °C';
  const coverage = number.format(samples) + ' GPU Offset Max readings across '
    + rows.length + (rows.length === 1 ? ' facility. ' : ' facilities. ');
  const median = rows.length === 1
    ? lowest.facility + ' had a median of ' + temperature(lowest.values[2]) + '.'
    : 'Facility medians spanned ' + temperature(highest.values[2] - lowest.values[2]) + ', from '
      + temperature(lowest.values[2]) + ' at ' + lowest.facility + ' to '
      + temperature(highest.values[2]) + ' at ' + highest.facility + '.';

  const tails = rows.filter(row => row.histogram?.length).map(row => {
    const count = row.histogram.reduce((total, [degree, samples]) => degree >= 100 ? total + samples : total, 0);
    return { row, count, share: count / row.samples };
  }).sort((first, second) => second.share - first.share || second.count - first.count);
  const warmest = tails[0];
  if (!warmest) return coverage + median;
  if (warmest.count === 0) {
    return coverage + median + ' Available temperature bins show no readings at or above 100 °C.';
  }

  const { row, count, share } = warmest;
  const rate = (share * 100).toFixed(2) + '%';
  const scope = tails.length < rows.length ? 'Among facilities with temperature bins, ' : '';
  const tail = scope + row.facility + (tails.length === 1 ? ' recorded ' : ' had the highest share, ')
    + number.format(count) + ' of ' + number.format(row.samples) + ' readings (' + rate + ') at or above 100 °C.';
  const stage = row.stages?.filter(stage => !stage.name.startsWith('('))
    .sort((first, second) => second.highSamples - first.highSamples)[0];
  const breakdown = stage?.highSamples > 0
    ? ' ' + stage.name + ' contributed ' + number.format(stage.highSamples) + ' of those readings.'
    : '';
  return coverage + median + ' ' + tail + breakdown + ' Use the applicable test-stage limits to assess failures.';
}

function FourWeekThermalFigure({ weeks }) {
  const element = useRef(null);
  const [actionStatus, setActionStatus] = useState('');
  const [hiddenSites, setHiddenSites] = useState([]);
  const [interpretationOpen, setInterpretationOpen] = useState(false);
  const interpretationId = useId();
  const { readings, valueRows } = useMemo(() => {
    const readings = weeks.map(week => new Map(week.rows.map(row => [row.facility + '/' + row.metric, row])));
    const valueRows = readings.flatMap((rows, weekIndex) => reportingFacilities.flatMap(facility =>
      weeklyThermalMetrics.flatMap(metric => {
        const row = rows.get(facility + '/' + metric.field);
        return row ? [[weeks[weekIndex].weekLabel, facility, metric.name, row.samples, ...row.values]] : [];
      })
    ));
    return { readings, valueRows };
  }, [weeks]);
  const headers = ['Week', 'Facility', 'Sensor', 'Samples', ...quartileLabels];
  const { width } = useYieldChart(element, true);

  useEffect(() => {
    if (!width) return;
    getInstanceByDom(element.current).setOption({
      animation: false, aria: { enabled: true, label: { description: thermalChartLabel } },
      ...thermalViolinOptions(weeks, readings, hiddenSites, width),
    }, { notMerge: true });
  }, [hiddenSites, readings, weeks, width]);

  function makeImage() {
    const chart = getInstanceByDom(element.current);
    chart.setOption({ legend: { show: true }, title: [{ id: 'thermal-site-title', show: true }] });
    try {
      return describedChartImage(chart, 'G548 · Thermal · Violin and box plots', { label: thermalCaption }, [],
        'Violin width shows estimated density. Boxes show the observed quartiles and range.');
    } finally {
      chart.setOption({ legend: { show: false }, title: [{ id: 'thermal-site-title', show: false }] });
    }
  }

  function exportValues() {
    try {
      downloadBoxPlotCsv('G548_Thermal_' + weeks.at(-1).weekId + '_four_weeks.csv', headers, valueRows);
      setActionStatus('CSV download started');
    } catch {
      setActionStatus('Could not export CSV');
    }
  }

  return <>
    <div className={styles.chartHeader}>
      <div>
        <h3>Thermal</h3>
        <p className={styles.muted}>{thermalCaption}</p>
      </div>
      <div className={styles.chartActions}>
        <button type="button" className={styles.interpretationButton} aria-expanded={interpretationOpen}
          aria-controls={interpretationId} onClick={() => setInterpretationOpen(open => !open)}>Interpretation</button>
        {valueRows.length > 0 && <button type="button" className={styles.copyButton} aria-label="Export four-week Thermal temperatures as CSV"
          onClick={exportValues}>Export CSV</button>}
        <CopyImageButton label="Copy four-week Thermal violin plot image" makeImage={makeImage} setActionStatus={setActionStatus}/>
      </div>
    </div>
    <section id={interpretationId} hidden={!interpretationOpen} className={styles.thermalInterpretation}
      aria-label="Thermal report interpretation">
      {interpretationOpen && <>
        <h4>{weeks.at(-1).weekLabel.toUpperCase()} conclusion</h4>
        <p>{thermalConclusion(readings.at(-1), hiddenSites)}</p>
      </>}
    </section>
    {actionStatus && <span className={styles.copyStatus} role="status">{actionStatus}</span>}
    <div className={styles.chartScroll} role="region" aria-label="Four-week Thermal chart" tabIndex={0}>
      <div ref={element} role="img" aria-label={thermalChartLabel} className={styles.thermalPlot}/>
    </div>
    <div className={styles.thermalSiteLegend}>
      <span>Site</span>
      <ChartLegend options={facilityChartLegend} hidden={hiddenSites} setHidden={setHiddenSites}
        label="Thermal sites"/>
    </div>
    {hiddenSites.length === reportingFacilities.length && <Status>Select a site to show its temperatures.</Status>}
    {valueRows.length > 0 ? <details className={styles.values}>
      <summary>View temperature statistics</summary>
      <p className={styles.muted}>Groups with fewer than {thermalMinSamples} samples are left blank in the chart.</p>
      <DataTable headers={headers} rows={valueRows.map(([week, facility, sensor, samples, ...values]) => [
        week, facility, sensor, number.format(samples), ...values.map(value => degrees.format(value)),
      ])}/>
    </details> : <Status>No Thermal measurements for these four weeks.</Status>}
  </>;
}

function WeeklyThermal({ query }) {
  const weeks = query.data?.weeks;
  return <section className={styles.chartPanel} aria-label="Four-week Thermal by facility">
    {weeks?.length ? <FourWeekThermalFigure weeks={weeks}/> : <>
      <h3>Thermal</h3>
      {query.isPending && <Status>Loading Thermal measurements…</Status>}
      {query.isError && <Status error>{query.error.message}</Status>}
      {weeks && <Status>No Thermal measurements for these four weeks.</Status>}
    </>}
  </section>;
}

function timestamp(value, timeZone, timeStyle = 'short') {
  return new Intl.DateTimeFormat('en-GB', { dateStyle: 'medium', timeStyle, timeZone }).format(new Date(value));
}

function ChartModePicker({ label, options, value, onChange }) {
  return <div className={styles.chartModePicker} role="group" aria-label={label}>
    {options.map(option => <button key={option} type="button"
      aria-pressed={option === value} onClick={() => onChange(option)}>{option}</button>)}
  </div>;
}

const nvlinkLaneTarget = { value: 5e-7, name: 'Target 5E-7' };
const nvlinkArchiveWeek = '2026-W51';


const nvlinkLinkNumbers = Array.from({ length: 18 }, (_, link) => String(link));
const nvlinkGpuNumbers = [0, 1];
const nvlinkCrossSiteMetrics = [
  { field: 'lane0', name: 'FEC Lane 0 BER' },
  { field: 'lane1', name: 'FEC Lane 1 BER' },
  { field: 'total', name: 'Total BER' },
];
const nvlinkCrossSiteLabel = 'Cross-site NVLink BER by physical link, GPU 0 left and GPU 1 right';
const nvlinkCrossSiteHeight = 682;
const nvlinkPcbPalette = { UMT: '#2564a7', VGT: '#b42335' };
const nvlinkPcbLegend = Object.entries(nvlinkPcbPalette).map(([field, color]) => ({ field, name: field, color }));

export function nvlinkCrossSiteOptions(rows, groups, {
  groupKey = 'facility', scaleRows, label = nvlinkCrossSiteLabel, weekIds = [],
} = {}) {
  const palette = groupKey === 'supplier' ? nvlinkPcbPalette : facilityChartPalette;
  const groupedWeeks = weekIds.length > 0;
  const slots = nvlinkLinkNumbers.flatMap(link =>
    (groupedWeeks ? weekIds : ['']).map(weekId => ({ link, weekId })));
  const points = new Map(rows.map(row => [
    [row.metric, row[groupKey], row.gpu, row.link, row.weekId ?? ''].join('/'), row,
  ]));
  const totalRows = rows.filter(row => row.metric === 'total');
  const totalLimits = new Set(totalRows.flatMap(row => row.recordedLimits ?? []));
  const [totalLimit] = totalLimits;
  const references = {
    lane0: nvlinkLaneTarget,
    lane1: nvlinkLaneTarget,
    total: totalLimits.size === 1 && totalRows.every(row => row.samplesWithLimit === row.samples)
      ? { value: totalLimit, name: 'Log limit ' + nvlink.format(totalLimit) } : null,
  };
  const berValues = [
    ...(scaleRows ?? rows).flatMap(row => row.values),
    nvlinkLaneTarget.value,
    ...(scaleRows ? scaleRows.flatMap(row => row.metric === 'total' ? row.recordedLimits ?? [] : [])
      : references.total ? [references.total.value] : []),
  ];
  const positive = berValues.filter(value => value > 0);
  const smallest = positive.length ? Math.min(...positive) : nvlinkLaneTarget.value;
  const largest = positive.length ? Math.max(...positive) : nvlinkLaneTarget.value;
  const zero = Math.floor(Math.log10(smallest)) - 1;
  const min = zero + (berValues.includes(0) ? 0 : 1);
  const max = Math.max(min + 1, Math.ceil(Math.log10(largest)));
  const chartValue = value => value === 0 ? zero : Math.log10(value);
  const grids = nvlinkCrossSiteMetrics.flatMap(({ field }, index) => nvlinkGpuNumbers.map(gpu => ({
    field, gpu, index, axisIndex: index * nvlinkGpuNumbers.length + gpu,
  })));
  const linkAxes = grids.map(({ axisIndex }) => ({
    gridIndex: axisIndex, type: 'category', data: nvlinkLinkNumbers, axisLabel: { interval: 0, fontSize: 10 },
    axisTick: { alignWithLabel: true },
    ...(groupedWeeks && { position: 'bottom', splitLine: {
      show: true, interval: 0, lineStyle: { color: '#d0d7dd' },
    } }),
  }));
  return {
    animation: false, aria: { enabled: true, label: { description: label } },
    title: [
      ...nvlinkGpuNumbers.map(gpu => ({
        text: 'GPU ' + gpu, left: gpu === 0 ? '27%' : '75%', top: 2, textAlign: 'center',
        textStyle: { fontSize: 14, fontWeight: 650 },
      })),
      ...nvlinkCrossSiteMetrics.map(({ field, name }, index) => ({
        text: name + (references[field] ? ' · ' + references[field].name : ''),
        left: 'center', top: percentOfHeight(35 + index * 204, nvlinkCrossSiteHeight),
        padding: 0, textStyle: { fontSize: 13, fontWeight: 600 },
      })),
    ],
    grid: grids.map(({ gpu, index }) => ({
      ...(gpu === 0 ? { left: 74, right: '51%' } : { left: '51%', right: 18 }),
      top: percentOfHeight(58 + index * 204, nvlinkCrossSiteHeight),
      height: percentOfHeight(152, nvlinkCrossSiteHeight),
      show: true, borderColor: '#b7c0c7', backgroundColor: gpu === 0 ? '#f4f6f8' : '#fbf6f6',
    })),
    xAxis: groupedWeeks ? [
      ...grids.map(({ axisIndex }) => ({
        gridIndex: axisIndex, type: 'category', show: false,
        data: slots.map(({ link, weekId }) => link + '/' + weekId),
      })),
      ...linkAxes,
    ] : linkAxes,
    yAxis: grids.map(({ gpu, axisIndex }) => ({
      gridIndex: axisIndex, type: 'value', min, max, interval: Math.max(1, Math.ceil((max - min) / 8)),
      axisLabel: { show: gpu === 0, formatter: value => value === zero ? '0' : (10 ** value).toExponential(0) },
      axisTick: { show: gpu === 0 }, splitLine: { lineStyle: { color: '#dde2e6' } },
    })),
    legend: {
      show: false, left: 'center', bottom: 4, selectedMode: false,
      data: groups.map(name => ({ name, icon: 'rect', itemStyle: { color: palette[name], borderWidth: 0 } })),
    },
    tooltip: {
      trigger: 'item', renderMode: 'richText', confine: true,
      formatter: ({ data }) => {
        const row = data.reading;
        if (!row) return '';
        const metric = nvlinkCrossSiteMetrics.find(({ field }) => field === row.metric);
        return [[row.weekId, row[groupKey], 'GPU ' + row.gpu, 'Link ' + row.link, metric.name].filter(Boolean).join(' · '),
          'Samples: ' + number.format(row.samples),
          ...quartileLabels.map((label, index) => label + ': ' + nvlink.format(row.values[index])),
          ...(row.samplesWithLimit ? [
            'Final log limit: ' + row.recordedLimits.map(nvlink.format).join(', '),
            'Above recorded limit: ' + number.format(row.aboveRecordedLimit) + ' / ' + number.format(row.samplesWithLimit),
          ] : [])].join('\n');
      },
    },
    series: grids.flatMap(({ field, gpu, axisIndex }) => groups.map((group, index) => ({
      type: 'boxplot', name: group, layout: 'vertical', clip: true,
      xAxisIndex: axisIndex, yAxisIndex: axisIndex, boxWidth: [groupedWeeks ? 1 : 2, 16],
      itemStyle: {
        color: groupedWeeks ? palette[group] + '99' : '#fff',
        borderColor: palette[group], borderWidth: groupedWeeks ? 1 : 1.3,
      },
      data: slots.map(({ link, weekId }) => {
        const row = points.get([field, group, gpu, link, weekId].join('/'));
        return row ? { value: row.values.map(chartValue), reading: row } : emptyBox;
      }),
      ...(index === 0 && references[field] && { markLine: {
        silent: true, symbol: 'none', label: { show: false },
        lineStyle: { color: '#b4232b', width: 1.3, type: 'dashed' },
        data: [{ yAxis: chartValue(references[field].value) }],
      } }),
    }))),
  };
}

function NvlinkCrossSiteChart({ rows, facilities, element, groupKey, scaleRows, label = nvlinkCrossSiteLabel, weekIds }) {
  useYieldChart(element);
  useEffect(() => {
    getInstanceByDom(element.current).setOption(nvlinkCrossSiteOptions(rows, facilities, { groupKey, scaleRows, label, weekIds }),
      { notMerge: true });
  }, [rows, facilities, groupKey, scaleRows, label, weekIds]);
  const minWidth = weekIds && Math.max(1040,
    100 + nvlinkLinkNumbers.length * nvlinkGpuNumbers.length * weekIds.length * (5 + 2.5 * facilities.length));
  return <div className={styles.chartScroll}>
    <div ref={element} role="img" aria-label={label} className={styles.nvlinkCrossSiteChart}
      style={minWidth ? { minWidth } : undefined}/>
  </div>;
}

function NvlinkLinkData({ rows, outcome, groupKey = 'facility', showWeek = false }) {
  const [open, setOpen] = useState(false);
  const groupLabel = groupKey === 'supplier' ? 'Vendor' : 'Facility';
  const headers = [...(showWeek ? ['Week'] : []), groupLabel,
    'GPU', 'Link', 'Metric', 'Samples', ...quartileLabels, 'Final log limit', 'Above limit / checked'];
  const tableRows = open ? rows.map(row => [
    ...(showWeek ? [row.weekId] : []), row[groupKey], 'GPU ' + row.gpu, row.link,
    nvlinkCrossSiteMetrics.find(metric => metric.field === row.metric).name,
    number.format(row.samples), ...row.values.map(nvlink.format),
    row.recordedLimits?.map(nvlink.format).join(', ') || '—',
    row.samplesWithLimit ? number.format(row.aboveRecordedLimit) + ' / ' + number.format(row.samplesWithLimit) : '—',
  ]) : [];

  return <details className={styles.nvlinkData} onToggle={event => setOpen(event.currentTarget.open)}>
    <summary>View GPU and Link data</summary>
    {open && <DataTable headers={headers} rows={tableRows}
      empty={'No ' + (outcome === 'PASS' ? 'Pass' : 'Fail') + ' GPU and Link measurements for the current selection.'}/>}
  </details>;
}

function NvlinkCrossSiteData({ report, stationReport, facilities, rows, outcome }) {
  const stationRows = stationReport.weeks.find(week => week.weekId === report.weekId)?.rows ?? [];
  const archives = report.coverage;
  const outcomes = ['PASS', 'FAIL'];
  const stationTableRows = facilities.map(facility => [
    facility,
    ...outcomes.map(result => {
      const entry = stationRows.find(row => row.facility === facility && row.outcome === result);
      return entry ? number.format(entry.stationRuns) : '—';
    }),
    ...outcomes.map(result => {
      const entry = archives.find(row => row.facility === facility && row.outcome === result);
      return number.format(entry?.archives ?? 0);
    }),
  ]);

  return <>
    <details className={styles.nvlinkData}>
      <summary>View station results</summary>
      <DataTable headers={['Facility', 'Pass station runs', 'Fail station runs', 'Pass BER archives', 'Fail BER archives']}
        rows={stationTableRows} empty="Select a site to show its station data."/>
    </details>
    <NvlinkLinkData rows={rows} outcome={outcome}/>
  </>;
}

function WeeklyNvlinkCrossSite({ report, stationReport }) {
  const element = useRef(null);
  const [actionStatus, setActionStatus] = useState('');
  const [outcome, setOutcome] = useState('PASS');
  const stationOutcome = outcome === 'PASS' ? 'SFC Pass runs' : 'SFC Fail runs';
  const [hidden, setHidden] = useState([]);
  const facilities = reportingFacilities.filter(facility => !hidden.includes(facility));
  const rows = (report?.rows ?? []).filter(row => row.outcome === outcome && facilities.includes(row.facility));
  const coverage = (report?.coverage ?? []).filter(entry => entry.outcome === outcome && facilities.includes(entry.facility));
  const available = new Set(coverage.map(entry => entry.facility));
  const missing = facilities.filter(facility => !available.has(facility)).join(', ');
  const sampleCount = coverage.reduce((total, site) => total + site.archives, 0);

  function makeImage() {
    const chart = getInstanceByDom(element.current);
    chart.setOption({ legend: { show: true } });
    try {
      return describedChartImage(chart, 'G548 · Cross-site NVLink BER',
        { label: report.weekId + ' · ' + stationOutcome }, [],
        'Final NvlinkPulsy BER by GPU and physical Link.');
    } finally {
      chart.setOption({ legend: { show: false } });
    }
  }

  function exportValues() {
    try {
      downloadBoxPlotCsv('G548_NVLink_' + report.weekId + '_' + outcome.toLowerCase() + '_by_link.csv',
        ['Week', 'Result', 'Facility', 'GPU', 'Link', 'Metric', 'Samples', ...quartileLabels,
          'Final log limits', 'Samples with recorded limit', 'Samples above recorded limit'],
        rows.map(row => [report.weekId, outcome, row.facility, row.gpu, row.link,
          nvlinkCrossSiteMetrics.find(metric => metric.field === row.metric).name, row.samples, ...row.values,
          row.recordedLimits?.join(', ') ?? '', row.samplesWithLimit ?? '', row.aboveRecordedLimit ?? '']));
      setActionStatus('CSV download started');
    } catch {
      setActionStatus('Could not export CSV');
    }
  }

  return <section className={styles.chartPanel} aria-label="Cross-site NVLink BER">
    <div className={styles.chartHeader}>
      <div>
        <h3>Cross-site NVLink BER</h3>
        {report && <p className={styles.muted}>{report.weekId} · {stationOutcome} · Final NvlinkPulsy BER</p>}
      </div>
      <div className={styles.chartActions}>
        <ChartModePicker label="Cross-site NVLink result" options={['Pass', 'Fail']}
          value={outcome === 'PASS' ? 'Pass' : 'Fail'} onChange={value => setOutcome(value.toUpperCase())}/>
        <button type="button" className={styles.copyButton} aria-label="Export cross-site NVLink BER as CSV"
          disabled={!rows.length} onClick={exportValues}>Export CSV</button>
        <CopyImageButton label="Copy cross-site NVLink BER image" disabled={!rows.length}
          makeImage={makeImage} setActionStatus={setActionStatus}/>
      </div>
    </div>
    {actionStatus && <span className={styles.copyStatus} role="status">{actionStatus}</span>}
    {report && <>
      <ChartLegend options={facilityChartLegend} hidden={hidden} setHidden={setHidden} label="Cross-site NVLink sites"/>
      {rows.length > 0 ? <>
        <p className={styles.muted}>{number.format(sampleCount)} matched station archives
          {missing && ' · Missing: ' + missing}</p>
        <NvlinkCrossSiteChart rows={rows} facilities={facilities} element={element}/>
        {report.outsideLinks.length > 0 && <p className={styles.muted}>
          Archive also contains {report.outsideLinks.map(link => 'Link ' + link).join(', ')}. This view shows Links 0–17.
        </p>}
      </> : <Status>{facilities.length ? 'No matched ' + (outcome === 'PASS' ? 'Pass' : 'Fail')
        + ' BER samples with GPU and physical Link for the selected week.' : 'Select a site to show its BER.'}</Status>}
      <NvlinkCrossSiteData report={report} stationReport={stationReport} facilities={facilities} rows={rows} outcome={outcome}/>
    </>}
  </section>;
}


function WeeklyNvlinkFourWeekComparison({ report }) {
  const element = useRef(null);
  const [actionStatus, setActionStatus] = useState('');
  const [mode, setMode] = useState('Cross-site');
  const [outcome, setOutcome] = useState('PASS');
  const [facility, setFacility] = useState(reportingFacilities[0]);
  const [hiddenSites, setHiddenSites] = useState([]);
  const [hiddenSuppliers, setHiddenSuppliers] = useState([]);
  const weeks = report.weeks;
  const bySupplier = mode === 'Vendor';
  const groupKey = bySupplier ? 'supplier' : 'facility';
  const options = bySupplier ? nvlinkPcbLegend : facilityChartLegend;
  const hidden = bySupplier ? hiddenSuppliers : hiddenSites;
  const groups = mode === 'Facility'
    ? [facility] : options.map(option => option.field).filter(field => !hidden.includes(field));
  const datasets = weeks.map(week => bySupplier ? week.pcbComparison : week);
  const scaleRows = datasets.flatMap(dataset => dataset?.rows ?? []);
  const partNumber = datasets.find(dataset => dataset?.partNumber)?.partNumber;
  const plottedWeeks = weeks.map((week, index) => ({
    weekId: week.weekId,
    rows: (datasets[index]?.rows ?? []).filter(row => row.outcome === outcome && groups.includes(row[groupKey])),
    coverage: (datasets[index]?.coverage ?? []).filter(row => row.outcome === outcome && groups.includes(row[groupKey])),
  }));
  const rows = plottedWeeks.flatMap(({ weekId, rows: measurements }) =>
    measurements.map(reading => ({ ...reading, weekId })));
  const plottedGroups = new Set(rows.map(row => row[groupKey]));
  const chartGroups = groups.filter(group => plottedGroups.has(group));
  const weekIds = plottedWeeks.map(week => week.weekId);
  const groupHeader = bySupplier ? 'Vendor' : 'Facility';
  const tableHeaders = ['Week', 'SFC result', ...(bySupplier ? ['Board part number'] : []), groupHeader,
    'GPU', 'Link', 'Metric', 'Samples', ...quartileLabels, 'Final log limits',
    'Samples with recorded limit', 'Samples above recorded limit'];
  const csvRows = rows.map(row => [
    row.weekId, row.outcome, ...(bySupplier ? [partNumber] : []), row[groupKey], 'GPU ' + row.gpu, row.link,
    nvlinkCrossSiteMetrics.find(metric => metric.field === row.metric).name, row.samples, ...row.values,
    row.recordedLimits?.join(', ') ?? '', row.samplesWithLimit ?? '', row.aboveRecordedLimit ?? '',
  ]);
  const exportView = mode === 'Facility' ? 'facility_' + facility.toLowerCase() : mode.toLowerCase();

  function makeImage() {
    const chart = getInstanceByDom(element.current);
    const view = mode === 'Facility' ? facility : mode;
    const result = outcome === 'PASS' ? 'SFC Pass runs' : 'SFC Fail runs';
    const description = [view, result, bySupplier ? partNumber : null, 'Final NvlinkPulsy BER']
      .filter(Boolean).join(' · ');
    const order = plottedWeeks.map(({ weekId, rows }) => weekId + (rows.length ? '' : ' (No samples)')).join(' → ');
    chart.setOption({ legend: { show: true } });
    try {
      return describedChartImage(chart, 'G548 · Four-week NVLink BER comparison', { label: description }, [],
        'Weeks within each Link, left to right: ' + order);
    } finally {
      chart.setOption({ legend: { show: false } });
    }
  }

  return weeks.length > 0 && <section className={styles.chartPanel} aria-label="Four-week NVLink BER comparison">
    <div className={styles.chartHeader}>
      <div>
        <h3>Four-week NVLink BER comparison</h3>
        {bySupplier && partNumber && <p className={styles.muted}>{partNumber}</p>}
      </div>
      <div className={styles.chartActions}>
        <ChartModePicker label="NVLink comparison dimension" options={['Cross-site', 'Facility', 'Vendor']}
          value={mode} onChange={setMode}/>
        {mode === 'Facility' && <select aria-label="NVLink comparison facility" value={facility}
          onChange={event => setFacility(event.target.value)}>
          {reportingFacilities.map(code => <option key={code} value={code}>{code}</option>)}
        </select>}
        <ChartModePicker label="Four-week NVLink SFC result" options={['Pass', 'Fail']}
          value={outcome === 'PASS' ? 'Pass' : 'Fail'} onChange={value => setOutcome(value.toUpperCase())}/>
        <button type="button" className={styles.copyButton} aria-label="Export four-week NVLink BER as CSV"
          disabled={!csvRows.length} onClick={() => downloadBoxPlotCsv(
            'G548_NVLink_' + weeks.at(-1).weekId + '_' + exportView + '_' + outcome.toLowerCase() + '_4weeks.csv',
            tableHeaders, csvRows)}>Export CSV</button>
        <CopyImageButton label="Copy four-week NVLink BER image" disabled={!rows.length}
          makeImage={makeImage} setActionStatus={setActionStatus}/>
      </div>
    </div>
    {actionStatus && <span className={styles.copyStatus} role="status">{actionStatus}</span>}
    {mode !== 'Facility' && <ChartLegend options={options} hidden={hidden}
      setHidden={bySupplier ? setHiddenSuppliers : setHiddenSites}
      label={bySupplier ? 'Four-week NVLink vendors' : 'Four-week NVLink sites'}/>}
    <ol className={styles.nvlinkWeekSlots} aria-label="Week order within each link">
      {plottedWeeks.map(({ weekId, rows }) => <li key={weekId}>
        <strong>{weekId}</strong>{!rows.length && <span>No samples</span>}
      </li>)}
    </ol>
    {rows.length ? <NvlinkCrossSiteChart rows={rows} facilities={chartGroups} element={element} groupKey={groupKey}
      scaleRows={scaleRows} weekIds={weekIds} label="Four-week NVLink BER by physical link, GPU 0 left and GPU 1 right"/>
      : <Status>{groups.length ? 'No matching BER samples.' : 'Select a group to show its BER.'}</Status>}
    <details className={styles.nvlinkData}>
      <summary>{bySupplier ? 'View vendor sample coverage' : 'View site sample coverage'}</summary>
      <DataTable headers={['Week', ...(bySupplier ? ['Vendor'] : []), 'Facility', 'SFC result', 'Matched archives']}
        empty="No matched archives for the current selection."
        rows={plottedWeeks.flatMap(({ weekId, coverage }) => coverage.map(row => [
          weekId, ...(bySupplier ? [row.supplier] : []), row.facility, outcome, number.format(row.archives),
        ]))}/>
    </details>
    <NvlinkLinkData rows={rows} outcome={outcome} groupKey={groupKey} showWeek/>
  </section>;
}

function WeeklyNvlinkLaneBer({ stationReport, report }) {
  const [outcome, setOutcome] = useState('PASS');
  const [failRange, setFailRange] = useState('Box detail');
  const weeks = stationReport.weeks.map(week => ({
    ...week,
    rows: week.rows.filter(row => reportingFacilities.includes(row.facility)),
  }));
  const groups = weeks.map(({ weekLabel, rows }) => ({
    name: weekLabel,
    rows: rows.filter(row => row.outcome === outcome && row.values),
    color: outcome === 'PASS' ? '#426600' : '#285a99',
    fill: outcome === 'PASS' ? '#dcebd1' : '#dceafb',
    verified: rows.length > 0,
  }));
  const hasArchive = outcome === 'PASS' && groups.some(group => group.rows.some(row => row.archivedRuns));
  const tableHeaders = ['Week', 'Facility', 'Station runs', ...(hasArchive ? ['Verified archived runs'] : []), 'BER measurements'];
  const tableRows = weeks.flatMap(({ weekLabel, rows }) => rows
    .filter(row => row.outcome === outcome)
    .map(row => [
      weekLabel, row.facility, number.format(row.stationRuns),
      ...(hasArchive ? [row.archivedRuns ? number.format(row.archivedRuns) : '—'] : []),
      row.samples ? number.format(row.samples) : '—',
    ]));
  const measurements = groups.flatMap(group => group.rows);
  const focusOnBoxes = outcome === 'FAIL' && failRange === 'Box detail';
  const lowestPositive = Math.min(nvlinkLaneTarget.value,
    ...measurements.flatMap(row => row.values.filter(value => value > 0)));
  const high = Math.max(nvlinkLaneTarget.value, ...measurements.map(row => row.values[4]));
  const logarithmic = !focusOnBoxes && high > lowestPositive * 10;
  const metric = {
    ...nvlinkBreach,
    label: outcome === 'FAIL' ? 'Fail · Lane BER threshold breaches' : 'Pass · Raw lane BER from archived logs',
  };
  const controls = <>
    <ChartModePicker label="NVLink result" options={['Pass', 'Fail']}
      value={outcome === 'PASS' ? 'Pass' : 'Fail'} onChange={result => setOutcome(result.toUpperCase())}/>
    {outcome === 'FAIL' && measurements.length > 0 && <ChartModePicker label="Fail BER range"
      options={['Box detail', 'Full range']} value={failRange} onChange={setFailRange}/>}
  </>;

  return <section className={styles.chartPanel} aria-label="NVLink lane BER by facility">
    <BoxPlotFigure groups={groups} metric={metric} period="weekly" title={nvlinkBreach.name}
      comparison={weeks.length > 1} weekId={weeks.at(-1)?.weekId} logarithmic={logarithmic} weeksOnX
      headerControls={controls} referenceLine={nvlinkLaneTarget} focusOnBoxes={focusOnBoxes} fileTag={outcome.toLowerCase()}>
      {!tableRows.length && <Status>No NVLink station results for this selection.</Status>}
      {tableRows.length > 0 && !measurements.length && <Status>
        Lane BER measurements are unavailable for {outcome === 'PASS' ? 'passing' : 'failed'} runs. {nvlinkLaneTarget.name}.
      </Status>}
      {measurements.length > 0 && focusOnBoxes && <p className={styles.muted}>
Focused scale expands the box range. Whiskers show the observed minimum and maximum.
      </p>}
      {hasArchive && <p className={styles.muted}>
        Pass BER comes from archived test logs matched to SFC station records.
      </p>}
      {measurements.length > 0 && <dl className={styles.weekSummary}>{groups.map(group => <div key={group.name}>
        <dt>{group.name}</dt><dd>{groupSummary(group)}</dd>
      </div>)}</dl>}
    </BoxPlotFigure>
    {tableRows.length > 0 && <DataTable headers={tableHeaders} rows={tableRows}/>}
    {outcome === 'FAIL' && (report?.nvlinkFailureLog || report?.comparisonWeek?.nvlinkFailureLog) && (
      <details className={styles.values}>
        <summary>Latest failure per facility · last two weeks</summary>
        <NvlinkFailureMeasurements report={report} period="weekly" showChart={false}/>
      </details>
    )}
  </section>;
}

function WeeklyNvlinkArchive({ query }) {
  if (query.isPending) return <Status>Loading NVLink snapshot…</Status>;
  if (query.isError) return <Status error>{query.error.message}</Status>;
  const { crossSite, station, distributions, sourceCutoff } = query.data;
  return <>
    <p className={styles.muted}>
      NVLink snapshot · {distributions.weekId} · {timestamp(sourceCutoff, distributions.timeZone, 'medium')}
    </p>
    {(distributions.rows.length > 0 || !crossSite.rows.length) &&
      <FacilityBoxPlot rows={distributions.rows} metric={nvlink}
        period="weekly" canConfirmMissing week={distributions} facilitiesOnX/>}
    <WeeklyNvlinkCrossSite report={crossSite} stationReport={station}/>
    <WeeklyNvlinkFourWeekComparison report={crossSite}/>
    <details className={styles.nvlinkHistory}>
      <summary>Four-week NVLink summary</summary>
      <WeeklyNvlinkLaneBer stationReport={station} report={distributions}/>
    </details>
  </>;
}

export function NvlinkFailureMeasurements({ report, period, facility = '', showChart = true }) {
  const isWeekly = period === 'weekly';
  const periods = isWeekly ? [report.comparisonWeek, report].filter(Boolean) : [report];
  const headers = [...(isWeekly ? ['Week'] : []), 'Facility', 'Matching logs', 'Station start time',
    'Lane', 'Measured BER', 'Threshold', 'Error code'];
  const matchingRows = entry => (entry.nvlinkFailureLog?.rows ?? []).filter(row =>
    (!facility || row.facility === facility) && (!isWeekly || reportingFacilities.includes(row.facility))
  );
  const groups = periods.map((entry, index) => {
    const matches = matchingRows(entry);
    const rows = matches.filter(row => row.values?.length === 5).map(row => ({ ...row, samples: row.matchedLogs }));
    return {
      name: entry.weekLabel ?? entry.date ?? entry.month ?? entry.quarter,
      rows,
      color: index === 0 ? nvlinkBreach.color : '#426600',
      fill: index === 0 ? '#e6effb' : '#eef3eb',
      verified: Boolean(entry.nvlinkFailureLog) && rows.length === matches.length,
    };
  });
  const boxRows = groups.flatMap(group => group.rows);
  const logarithmic = boxRows.length > 0 && Math.max(...boxRows.map(row => row.values[4])) >
    10 * Math.min(...boxRows.map(row => row.values[0]));
  const rows = periods.flatMap(entry => matchingRows(entry).map(row => [
    ...(isWeekly ? [entry.weekLabel] : []), row.facility, number.format(row.matchedLogs),
    timestamp(row.testAt, report.timeZone, 'medium'), row.lane, row.ber.toExponential(),
    row.threshold.toExponential(), row.errorCode,
  ]));

  return <section className={styles.weekComparison} aria-label="NVLink measured BER from failure logs">
    {showChart && boxRows.length > 0 && <BoxPlotFigure groups={groups} metric={nvlinkBreach} period={period}
      title={nvlinkBreach.name} comparison={groups.length > 1} weekId={report.weekId} logarithmic={logarithmic} facilitiesOnX>
      {(logarithmic || !isWeekly) && <p className={styles.muted}>
        {isWeekly ? 'Log scale' : 'One measured lane BER per matching station failure log · threshold breaches only'}
        {!isWeekly && logarithmic && ' · log scale'}
      </p>}
      <dl className={styles.weekSummary}>{groups.map(group => <div key={group.name}>
        <dt>{group.name}</dt>
        <dd>{group.rows.length > 0 ? groupSummary(group) : 'Box plot data unavailable'}</dd>
      </div>)}</dl>
    </BoxPlotFigure>}
    <h4>Measured lane BER in NVLink failure logs</h4>
    {!isWeekly && <p className={styles.muted}>SFC station logs · latest reported threshold breach per facility · {report.timeZone}</p>}
    {periods.map(entry => {
      const log = entry.nvlinkFailureLog;
      const label = entry.weekLabel ?? entry.date ?? entry.month ?? entry.quarter;
      if (!log) return <p key={label} className={styles.muted}>{label} · Failure log data unavailable</p>;
      const noMatches = matchingRows(entry).length === 0;
      if (isWeekly) return noMatches
        ? <p key={label} className={styles.muted}>{label} · No matching lane BER breaches</p>
        : null;
      return <p key={label} className={styles.muted}>
        {label} · {log.mode === 'snapshot' ? 'Snapshot saved' : 'Queried'} {timestamp(log.queriedAt, report.timeZone)}
        {noMatches && ' · No matching lane BER breaches'}
      </p>;
    })}
    {rows.length > 0 && <DataTable headers={headers} rows={rows}/>}
  </section>;
}

const yieldRate = new Intl.NumberFormat('en-US', {
  style: 'percent', minimumFractionDigits: 2, maximumFractionDigits: 2,
});
const noYieldData = 'N/D';
const displayRate = value => Number.isFinite(value) ? yieldRate.format(value) : noYieldData;
const displayYieldCount = value => Number.isFinite(value) ? number.format(value) : noYieldData;
const lpyTarget = 0.95;
const lpyTargetLabel = '95%';
const belowLpyTarget = value => Number.isFinite(value) && value < lpyTarget;
const yieldMetrics = [
  { field: 'fpy', name: 'FPY', color: '#e9c400', labelColor: '#745900' },
  { field: 'apy', name: 'APY', color: '#3466a3' },
  { field: 'lpy', name: 'LPY', color: 'var(--accent)' },
];
const targetColor = '#b4232b';
const targetName = 'Target ' + lpyTargetLabel;
const yieldLegend = [
  { field: 'inputs', name: 'Volume', color: 'var(--link)' },
  ...yieldMetrics,
  { field: 'target', name: targetName, color: targetColor },
];
const stationYieldLegend = [{ ...yieldLegend[0], name: 'Inputs' }, ...yieldLegend.slice(1)];
const yieldTargetSeries = {
  type: 'line', name: targetName, silent: true, data: [],
  markLine: {
    silent: true, symbol: 'none', label: { show: false },
    lineStyle: { color: targetColor, width: 1.5, type: 'dashed' },
    data: [{ yAxis: lpyTarget }],
  },
};
const facilityYieldStations = ['AST', 'FLA', 'FCT', 'FC2', 'IOT', 'IST', 'FPF', 'NVL'];
const allYieldStations = 'ALL';
const yieldPlatforms = ['GB200', 'GB300'];
const chartLeft = 48;
const chartRight = 8;
const percent = new Intl.NumberFormat('en-US', { style: 'percent' });

function YieldValue({ value, field, highlightReference = false }) {
  const isLpy = field === 'lpy';
  const shouldHighlight = (isLpy || highlightReference) && Number.isFinite(value) && value !== lpyTarget;
  if (!shouldHighlight) return <span>{displayRate(value)}</span>;

  const below = belowLpyTarget(value);
  const status = (below ? 'Below ' : 'Above ') + lpyTargetLabel + (isLpy ? ' LPY target' : ' reference');
  return <span className={below ? styles.yieldBelowTarget : styles.yieldAboveTarget} title={status} aria-description={status}>
    {displayRate(value)}
  </span>;
}

function inputCountLabel(fontSize) {
  return {
    show: true,
    position: 'top', distance: 4, color: '#233c26', fontSize, fontWeight: 650,
    textBorderColor: '#fff', textBorderWidth: 2, rotate: 0,
    formatter: ({ value }) => Number.isFinite(value) ? number.format(value) : '',
  };
}

function missingInputMarks(categories, values, label) {
  return {
    silent: true, symbol: 'circle', symbolSize: 1, itemStyle: { color: 'transparent' },
    label: { ...label, color: '#4e5963', formatter: noYieldData },
    data: categories.flatMap((category, index) => Number.isFinite(values[index]) ? [] : [{ coord: [category, 0] }]),
  };
}

function StationYieldChart({ code, rows, hidden, setHidden }) {
  const element = useRef(null);
  const label = code + ' FPY, APY and LPY by station, test inputs';
  const { width } = useYieldChart(element, true);
  const widestCount = Math.max(...rows.map(row => displayYieldCount(row.inputs).length));
  const minStationWidth = rows.length * Math.max(5, widestCount * 0.66 + 0.35);

  useEffect(() => {
    if (!width) return;
    const theme = getComputedStyle(element.current);
    const inputsColor = theme.getPropertyValue('--link').trim();
    const lpyColor = theme.getPropertyValue('--accent').trim();
    const fontSize = parseFloat(theme.fontSize);
    const axisText = { color: chartText, fontSize, fontFamily: theme.fontFamily };
    const left = Math.max(60, fontSize * 4);
    const right = Math.max(78, fontSize * 5);
    const stations = rows.map(row => row.station);
    const stationLabelWidth = Math.max(20, (width - left - right) / stations.length - 8);
    const stationLineHeight = fontSize + 3;
    const stationFont = `${fontSize}px ${theme.fontFamily}`;
    const widestStation = Math.max(...stations.map(station => chartFormat.getTextRect(station, stationFont).width));
    const stationLabelLines = Math.ceil(widestStation / (stationLabelWidth - 8));
    const inputValues = rows.map(row => row.inputs ?? null);
    const inputLabel = { ...inputCountLabel(fontSize), fontFamily: theme.fontFamily };
    const inputsVisible = !hidden.includes('inputs');
    const targetVisible = !hidden.includes('target');
    const metrics = yieldMetrics.filter(metric => !hidden.includes(metric.field));
    const rates = metrics.map(({ field, name, color }) => {
      const lineColor = field === 'lpy' ? lpyColor : color;
      return {
        type: 'line', name, data: rows.map(row => row[field] ?? null), connectNulls: false,
        symbol: 'circle', symbolSize: 7,
        itemStyle: { color: lineColor, ...(field === 'lpy' && { borderColor: inputsColor, borderWidth: 1 }) },
        lineStyle: { color: lineColor, width: 2.5 },
        ...(field === 'lpy' && targetVisible && {
          markPoint: {
            silent: true, symbol: 'diamond', symbolSize: 12, label: { show: false },
            data: rows.filter(row => Number.isFinite(row.lpy) && row.lpy !== lpyTarget).map(row => ({
              coord: [row.station, row.lpy],
              itemStyle: belowLpyTarget(row.lpy)
                ? { color: '#f4c84a', borderColor: '#715000', borderWidth: 1 }
                : { color: '#c62d3a', borderColor: '#7b1520', borderWidth: 1 },
            })),
          },
        }),
      };
    });
    const inputs = {
      type: 'bar', name: 'Inputs', yAxisIndex: 1, barMaxWidth: 50,
      data: inputValues, itemStyle: { color: inputsColor },
      label: inputLabel,
      markPoint: missingInputMarks(stations, inputValues, inputLabel),
    };

    getInstanceByDom(element.current).setOption({
      animation: false, aria: { enabled: true, label: { description: label } },
      textStyle: axisText,
      grid: { left, right, top: Math.max(40, fontSize * 2.5), bottom: Math.max(34, stationLabelLines * stationLineHeight + 14) },
      xAxis: { type: 'category', data: stations, axisLabel: {
        ...axisText, interval: 0, hideOverlap: false, showMinLabel: true, showMaxLabel: true,
        width: stationLabelWidth, overflow: 'breakAll', lineHeight: stationLineHeight,
      } },
      yAxis: [
        {
          type: 'value', name: 'Yield (%)', min: 0, max: 1, interval: .25,
          show: metrics.length > 0 || targetVisible, nameTextStyle: axisText,
          axisLabel: { ...axisText, formatter: value => percent.format(value) }, splitLine: { show: false },
        },
        {
          type: 'value', name: 'Inputs', position: 'right', min: 0, minInterval: 1,
          boundaryGap: [0, '16%'], show: inputsVisible, splitLine: { show: false }, nameTextStyle: axisText,
          axisLabel: { ...axisText, formatter: value => number.format(value) },
        },
      ],
      tooltip: {
        trigger: 'axis', axisPointer: { type: 'none' }, renderMode: 'richText', textStyle: axisText,
        formatter: ([point]) => {
          if (!point) return '';
          const row = rows[point.dataIndex];
          const heading = code + ' · ' + row.station;
          return row.missing ? heading + '\n' + noYieldData : [
            heading,
            ...(inputsVisible ? ['Inputs: ' + displayYieldCount(row.inputs)] : []),
            ...metrics.map(({ field, name }) => name + ': ' + displayRate(row[field])),
          ].join('\n');
        },
      },
      series: [...(inputsVisible ? [inputs] : []), ...rates, ...(targetVisible ? [yieldTargetSeries] : [])],
    }, { notMerge: true });
  }, [code, hidden, label, rows, width]);

  return <>
    <ChartLegend options={stationYieldLegend} hidden={hidden} setHidden={setHidden} label={code + ' station yield legend'}/>
    <div className={styles.chartScroll} role="region" aria-label={code + ' station chart'} tabIndex={0}>
      <div ref={element} role="img" aria-label={label} className={styles.stationYieldChart}
        style={{ minWidth: `max(405px, calc(max(60px, 4em) + max(78px, 5em) + ${minStationWidth}em))` }}/>
    </div>
  </>;
}

function stationLpyStatus(value) {
  if (!Number.isFinite(value)) return 'missing';
  return belowLpyTarget(value) ? 'below' : 'met';
}

function stationLpySummary(stations, stationTotal) {
  if (!stationTotal) return 'No LPY data.';
  const total = number.format(stationTotal);
  if (!stations.length) return '0 of ' + total + ' stations match the current filters.';
  const totals = { met: 0, below: 0, missing: 0 };
  for (const row of stations) totals[stationLpyStatus(row.lpy)]++;
  const { met, below, missing } = totals;
  const target = 'met the ' + lpyTargetLabel + ' LPY target';
  if (met === stationTotal) {
    return (met === 1 ? '1 station ' : 'All ' + total + ' stations ') + target + '.';
  }
  return [
    number.format(met) + ' of ' + total + ' stations ' + target,
    number.format(below) + ' below target',
    ...(missing ? [number.format(missing) + ' N/D'] : []),
  ].join(' · ');
}

function FacilityStationYield({ facility, stationOptions, selectedStations, onChangeStations, expanded, onExpandedChange }) {
  const [hidden, setHidden] = useState([]);
  const [lpyFilter, setLpyFilter] = useState('all');
  const { code, stations } = facility;
  const showLpySummary = code === 'WIN2';
  const rows = useMemo(() => {
    const byStation = new Map(stations.map(row => [row.station, row]));
    const selected = stationOptions.filter(station => selectedStations.includes(station))
      .map(station => byStation.get(station) ?? { station, missing: true });
    return lpyFilter === 'all' ? selected : selected.filter(row => stationLpyStatus(row.lpy) === lpyFilter);
  }, [stations, stationOptions, selectedStations, lpyFilter]);
  const headers = ['Station', 'Inputs', ...yieldMetrics.map(metric => metric.name)];
  const values = rows.map(row => [
    row.station, displayYieldCount(row.inputs),
    ...yieldMetrics.map(({ field }) => <YieldValue key={field} value={row[field]} field={field}/>),
  ]);
  let empty = 'Select stations to display.';
  if (!stationOptions.length) empty = 'No yield records.';
  else if (lpyFilter !== 'all' && selectedStations.length) empty = 'No stations match the LPY target filter.';

  return <details className={styles.facilityStationYield} aria-label={code + ' station yield'}
    open={expanded} onToggle={event => onExpandedChange(event.currentTarget.open)}>
    <summary>{code}</summary>
    {(showLpySummary || stationOptions.length > 0) && <div className={styles.stationYieldToolbar}>
      {showLpySummary && <>
        <p className={styles.stationLpySummary} role="status"
          title="Counts follow the current filters. The total covers the selected week and platform.">
          {stationLpySummary(rows, stationOptions.length)}
        </p>
        <label className={styles.stationLpyFilter}>LPY target <select value={lpyFilter}
          disabled={!stations.length} onChange={event => setLpyFilter(event.target.value)}>
          <option value="all">All stations</option>
          <option value="met">Met target</option>
          <option value="below">Below target</option>
        </select></label>
      </>}
      {stationOptions.length > 0 && <YieldChecklistPicker label="Stations" searchLabel="Find station" options={stationOptions}
        selected={selectedStations} onChange={onChangeStations}/>}
    </div>}
    {expanded && rows.length > 0 && <StationYieldChart code={code} rows={rows} hidden={hidden} setHidden={setHidden}/>}
    <DataTable headers={headers} rows={values} empty={empty}/>
  </details>;
}

function YieldStationDetails({ facilities, week }) {
  const [stationSelections, setStationSelections] = useState({});
  const [expandedFacilities, setExpandedFacilities] = useState({ [reportingFacilities[0]]: true, WIN2: true });
  if (!week || !facilities.length) return null;

  return <section className={styles.yieldStationDetails} aria-label="Station details">
    <h3>Station details · {week}</h3>
    <div className={styles.stationYieldList}>
      {facilities.map(facility => {
        const { code } = facility;
        const recorded = [...new Set(facility.stations.map(row => row.station))];
        const stationOptions = code === 'WIN2' ? [
          ...facilityYieldStations.filter(station => recorded.includes(station)),
          ...recorded.filter(station => !facilityYieldStations.includes(station)),
        ] : facilityYieldStations;
        const selected = stationSelections[code]?.filter(station => stationOptions.includes(station)) ?? stationOptions;
        return <FacilityStationYield key={code} facility={facility} stationOptions={stationOptions} selectedStations={selected}
          onChangeStations={stations => setStationSelections(previous => ({
            ...previous, [code]: stations.length === stationOptions.length ? undefined : stations,
          }))}
          expanded={Boolean(expandedFacilities[code])}
          onExpandedChange={open => setExpandedFacilities(previous => Boolean(previous[code]) === open
            ? previous : { ...previous, [code]: open })}/>;
      })}
    </div>
  </section>;
}

function useYieldChart(element, measureSize = false) {
  const [size, setSize] = useState({ width: 0, height: 0 });
  useEffect(() => {
    const container = element.current;
    const chart = init(container);
    function measure() {
      if (!measureSize) return;
      const width = chart.getWidth();
      const height = chart.getHeight();
      setSize(previous => previous.width === width && previous.height === height ? previous : { width, height });
    }
    measure();
    const observer = new ResizeObserver(() => {
      chart.resize();
      measure();
    });
    observer.observe(container);
    return () => { observer.disconnect(); chart.dispose(); };
  }, [element, measureSize]);
  return size;
}

function ChartLegend({ options, hidden, setHidden, label = 'Chart legend' }) {
  return <div className={styles.chartLegend} role="group" aria-label={label}>
    {options.map(({ field, name, color }) => <button key={field} type="button"
      aria-pressed={!hidden.includes(field)} onClick={() => setHidden(previous => previous.includes(field)
        ? previous.filter(value => value !== field) : [...previous, field])}>
      <span className={styles.chartLegendSwatch} style={{ backgroundColor: color }} aria-hidden="true"/>
      {name}
    </button>)}
  </div>;
}

export function buildWeekChartLayout(width, height, labels, inputValues, volumeMax) {
  const fontSize = Math.max(10, Math.min(16, Math.round(width / 65) + 7));
  const volumeCeiling = Math.ceil(volumeMax * 1.2);
  const left = Math.max(chartLeft, Math.ceil(number.format(volumeCeiling).length * fontSize * 0.66) + 6);
  const volumeLabel = inputCountLabel(Math.min(18, fontSize + 1));
  const labelFont = `${volumeLabel.fontWeight} ${volumeLabel.fontSize}px system-ui`;
  const labelWidth = Math.ceil(Math.max(...[displayYieldCount(volumeMax), noYieldData]
    .map(text => chartFormat.getTextRect(text, labelFont).width))) + 4;
  const initialSlot = (width - left - chartRight) / labels.length;
  const right = Math.max(chartRight, Math.ceil((labelWidth - initialSlot) / 2) + 2);
  const slotWidth = (width - left - right) / labels.length;
  const labelRows = Math.min(labels.length, Math.ceil(labelWidth / slotWidth));
  const staggered = labelRows > 1;
  const rowHeight = volumeLabel.fontSize + 4;
  const labelSpace = staggered ? labelRows * rowHeight + 6 : 0;
  const rotate = slotWidth < fontSize * 2.4 ? 55 : 0;
  const bottom = rotate ? 36 : fontSize + 12;
  const yieldTop = Math.round(height * 0.1);
  const volumeTop = Math.min(height - bottom - 40, Math.max(height * 0.66, Math.ceil(height * 0.53) + labelSpace));
  const categories = { type: 'category', data: labels, boundaryGap: true, axisTick: { show: false } };
  const axisText = { fontSize, color: chartText, margin: 4 };
  const axisName = { align: 'right', color: chartText, fontSize: Math.min(fontSize, 12) };
  const volumeMarks = missingInputMarks(labels, inputValues, volumeLabel);
  if (staggered) {
    volumeMarks.label.formatter = ({ data }) => data.displayValue;
    volumeMarks.data = labels.map((category, index) => ({
      coord: [category, volumeCeiling],
      displayValue: displayYieldCount(inputValues[index]),
      label: {
        distance: 4 + index % labelRows * rowHeight,
        color: Number.isFinite(inputValues[index]) ? volumeLabel.color : '#4e5963',
      },
    }));
  }
  return {
    rateFontSize: Math.max(9, fontSize - 2),
    volumeLabel: { ...volumeLabel, show: !staggered },
    volumeMarks,
    ...(staggered && { volumeGuides: {
      silent: true, symbol: 'none', label: { show: false },
      lineStyle: { color: '#829187', width: 1, type: 'dotted' },
      data: labels.flatMap((category, index) => Number.isFinite(inputValues[index])
        ? [[{ coord: [category, inputValues[index]] }, { coord: [category, volumeCeiling] }]] : []),
    } }),
    axes: {
      textStyle: { fontFamily: 'system-ui', color: chartText },
      grid: [
        { left, right, top: yieldTop, height: Math.min(height * 0.43, volumeTop - labelSpace - yieldTop) },
        { left, right, top: volumeTop, bottom },
      ],
      xAxis: [
        { ...categories, gridIndex: 0, axisLabel: { show: false }, axisLine: { show: false } },
        { ...categories, gridIndex: 1, axisLabel: {
          ...axisText, interval: 0, hideOverlap: false, showMinLabel: true, showMaxLabel: true,
          rotate, fontWeight: 600,
        } },
      ],
      yAxis: [
        {
          gridIndex: 0, type: 'value', name: 'Yield', nameGap: 7, min: 0, max: 1, interval: 0.2,
          nameTextStyle: axisName, axisLabel: { ...axisText, formatter: value => percent.format(value) },
          splitLine: { show: false },
        },
        {
          gridIndex: 1, type: 'value', name: 'Volume', nameLocation: staggered ? 'start' : 'end',
          nameGap: staggered ? 16 : 7, min: 0,
          max: volumeCeiling, interval: volumeCeiling,
          nameTextStyle: axisName, axisLabel: { ...axisText, formatter: displayYieldCount },
          splitLine: { show: false },
        },
      ],
    },
  };
}

function FacilityYieldChart({ code, station, weeks, rows, volumeMax, week, hidden }) {
  const element = useRef(null);
  const stationLabel = station === allYieldStations ? 'highest-input station' : station;
  const label = code + ' ' + stationLabel + ' weekly yield, FPY, APY, LPY and inputs';
  const { width, height } = useYieldChart(element, true);

  useEffect(() => {
    if (!width || !height) return;
    const theme = getComputedStyle(element.current);
    const volumeColor = theme.getPropertyValue('--link').trim();
    const lpyColor = theme.getPropertyValue('--accent').trim();
    const selectedOutline = theme.getPropertyValue('--text').trim();
    const labels = weeks.map(entry => entry.weekLabel.toUpperCase());
    const inputValues = rows.map(row => row?.inputs ?? null);
    const { axes, rateFontSize, volumeLabel, volumeMarks, volumeGuides } = buildWeekChartLayout(
      width, height, labels, inputValues, volumeMax,
    );
    const showVolume = !hidden.includes('inputs');
    const showTarget = !hidden.includes('target');
    const metrics = yieldMetrics.filter(metric => !hidden.includes(metric.field))
      .map(metric => metric.field === 'lpy' ? { ...metric, color: lpyColor } : metric);
    const rates = metrics.map(({ field, name, color, labelColor }) => ({
      type: 'line', name, data: rows.map(row => row?.[field] ?? null),
      symbol: 'circle', symbolSize: 4, connectNulls: false,
      lineStyle: { color, width: 1.6 },
      itemStyle: { color, ...(field === 'lpy' && { borderColor: volumeColor, borderWidth: 1 }) },
      label: {
        show: true, position: field === 'fpy' ? 'bottom' : 'top',
        color: labelColor ?? (field === 'lpy' ? volumeColor : color), fontSize: rateFontSize,
        formatter: ({ value }) => Number.isFinite(value) ? percent.format(value) : '',
      },
      labelLayout: { hideOverlap: true },
    }));
    const volume = {
      type: 'bar', name: 'Volume', xAxisIndex: 1, yAxisIndex: 1, barMaxWidth: 34,
      itemStyle: { color: volumeColor },
      data: inputValues.map((value, index) => {
        if (value == null) return null;
        return weeks[index].weekId === week
          ? { value, itemStyle: { color: volumeColor, borderColor: selectedOutline, borderWidth: 1.5 } }
          : value;
      }),
      label: volumeLabel,
      markPoint: volumeMarks,
      markLine: volumeGuides,
    };
    getInstanceByDom(element.current).setOption({
      animation: false, aria: { enabled: true, label: { description: label } },
      ...axes,
      tooltip: {
        trigger: 'axis', axisPointer: { type: 'none' }, renderMode: 'richText',
        formatter: ([point]) => {
          if (!point) return '';
          const row = rows[point.dataIndex];
          const heading = code + ' · ' + (row?.station ?? stationLabel) + ' · ' + labels[point.dataIndex];
          return row ? [
            heading,
            ...(showVolume ? ['Volume: ' + displayYieldCount(row.inputs)] : []),
            ...metrics.map(({ field, name }) => name + ': ' + displayRate(row[field])),
          ].join('\n') : heading + '\n' + noYieldData;
        },
      },
      series: [...rates, ...(showTarget ? [yieldTargetSeries] : []), ...(showVolume ? [volume] : [])],
    }, { notMerge: true });
  }, [code, height, hidden, label, rows, stationLabel, volumeMax, week, weeks, width]);

  return <div ref={element} role="img" aria-label={label} className={styles.buildWeekChart}/>;
}

function FacilityBuildWeek({ code, station, weeks, rows, volumeMax, week, hidden, pending, unavailable }) {
  const metrics = [
    ...(station === allYieldStations ? [{ field: 'station', name: 'Station' }] : []),
    { field: 'inputs', name: 'Volume' }, ...yieldMetrics,
  ];
  const empty = !rows.some(Boolean);
  const message = empty && (pending ? 'Loading yield data…' : unavailable ? 'Yield data unavailable' : noYieldData);
  return <section className={styles.buildWeekPanel} aria-label={code + ' Build Week'}>
    <h3>{code} Build Week</h3>
    <div className={styles.buildWeekPlot}>
      {weeks.length ? <FacilityYieldChart code={code} station={station} weeks={weeks} rows={rows}
        volumeMax={volumeMax} week={week} hidden={hidden}/> : <div className={styles.buildWeekChart}/>}
      {message && <p className={styles.buildWeekEmpty} title={message === noYieldData ? 'No yield records' : undefined}>{message}</p>}
    </div>
    {weeks.length > 0 && <div className={styles.buildWeekScroll} role="region" aria-label={code + ' weekly values table'} tabIndex={0}>
      <table className={styles.buildWeekValues} aria-label={code + ' weekly yield values'}>
        <colgroup><col style={{ width: chartLeft }}/><col span={weeks.length}/></colgroup>
        <thead><tr>
          <th scope="col">Week</th>
          {weeks.map(({ weekId, weekLabel }) => <th key={weekId} scope="col" title={weekId}
            className={weekId === week ? styles.buildWeekSelected : undefined}>{weekLabel.toUpperCase()}</th>)}
        </tr></thead>
        <tbody>{metrics.map(({ field, name }) => <tr key={field}>
          <th scope="row">{name}</th>
          {rows.map((row, index) => {
            const { weekId } = weeks[index];
            const value = row?.[field];
            let cell;
            if (field === 'station') cell = value ?? noYieldData;
            else if (field === 'inputs') cell = displayYieldCount(value);
            else cell = <YieldValue value={value} field={field} highlightReference/>;
            return <td key={weekId} title={row ? undefined : 'No yield records'}
              className={weekId === week ? styles.buildWeekSelected : undefined}>
              {cell}
            </td>;
          })}
        </tr>)}</tbody>
      </table>
    </div>}
  </section>;
}

function StationYieldComparison({ accountId, station, week, platform, pending, unavailable, selectedFacilities }) {
  const [hidden, setHidden] = useState([]);
  const trend = useQuery({
    queryKey: ['g548-weekly-yield-trend', accountId, week, station, platform],
    queryFn: () => api('/api/products/G548/weekly/yield-trend?' + new URLSearchParams({ week, station, platform })),
    enabled: Boolean(week && selectedFacilities.length),
    staleTime: 3600000,
    refetchInterval: 3600000,
  });
  const weeks = trend.data?.weeks ?? [];
  const panels = useMemo(() => {
    const weeklyRows = weeks.map(({ rows }) => new Map(rows.map(row => [row.facility, row])));
    return reportingFacilities.map(code => ({
      code,
      rows: weeklyRows.map(rows => rows.get(code) ?? null),
    }));
  }, [weeks]);
  const volumeMax = Math.max(1, ...panels.flatMap(({ rows }) => rows.map(row => row?.inputs ?? 0)));
  const visiblePanels = panels.filter(({ code }) => selectedFacilities.includes(code));
  if (visiblePanels.length === 0) return <Status>Select facilities to display yield.</Status>;

  return <section aria-label="Station yield comparison">
    <ChartLegend options={yieldLegend} hidden={hidden} setHidden={setHidden} label="Weekly yield legend"/>
    {trend.isError && <Status error>{trend.error.message}</Status>}
    <div className={styles.buildWeekGrid} role="region" aria-label="Weekly yield by facility" tabIndex={0}>
      {visiblePanels.map(({ code, rows }) => <FacilityBuildWeek key={code} code={code} station={station} weeks={weeks} rows={rows}
        volumeMax={volumeMax} week={week} hidden={hidden} pending={pending || (Boolean(week) && trend.isPending)}
        unavailable={unavailable || trend.isError}/>)}
    </div>
  </section>;
}

function YieldChecklistPicker({ label, searchLabel, options, selected, onChange }) {
  const [open, setOpen] = useState(false);
  const [search, setSearch] = useState('');
  const picker = useRef(null);
  const trigger = useRef(null);
  const panel = useRef(null);
  const searchInput = useRef(null);
  const id = useId();

  useEffect(() => {
    if (!open) return;
    const menu = panel.current;
    function position() {
      const bounds = trigger.current.getBoundingClientRect();
      const { clientWidth, clientHeight } = document.documentElement;
      const below = clientHeight - bounds.bottom - 8;
      const above = bounds.top - 8;
      const placeAbove = below < menu.scrollHeight && above > below;
      menu.style.left = Math.max(8, Math.min(bounds.left, clientWidth - menu.offsetWidth - 8)) + 'px';
      menu.style.top = placeAbove ? 'auto' : (bounds.bottom + 4) + 'px';
      menu.style.bottom = placeAbove ? (clientHeight - bounds.top + 4) + 'px' : 'auto';
      menu.style.maxHeight = Math.max(0, placeAbove ? above : below) + 'px';
    }
    function closeOutside(event) {
      if (!picker.current?.contains(event.target)) setOpen(false);
    }
    position();
    searchInput.current.focus({ preventScroll: true });
    document.addEventListener('pointerdown', closeOutside, true);
    window.addEventListener('scroll', position, true);
    window.addEventListener('resize', position);
    return () => {
      document.removeEventListener('pointerdown', closeOutside, true);
      window.removeEventListener('scroll', position, true);
      window.removeEventListener('resize', position);
    };
  }, [open]);

  const matches = options.filter(code => code.toUpperCase().includes(search.trim().toUpperCase()));
  const allSelected = selected.length === options.length;
  return <div ref={picker} onBlur={event => {
    if (event.relatedTarget && !event.currentTarget.contains(event.relatedTarget)) setOpen(false);
  }} onKeyDown={event => {
    if (event.key === 'Escape' && open) {
      event.preventDefault();
      setOpen(false);
      trigger.current.focus();
    }
  }}>
    <button ref={trigger} className={styles.yieldPickerTrigger} type="button" aria-expanded={open}
      aria-controls={open ? id : undefined} onClick={() => {
        if (!open) setSearch('');
        setOpen(!open);
      }}>
      {label} · {selected.length} of {options.length}<span aria-hidden="true">{open ? '▴' : '▾'}</span>
    </button>
    {open && <fieldset ref={panel} id={id} className={styles.yieldPickerChoices}>
      <legend>Choose {label.toLowerCase()}</legend>
      <label>{searchLabel} <input ref={searchInput} type="search" value={search}
        onChange={event => setSearch(event.target.value)}/></label>
      <label><input type="checkbox" checked={allSelected}
        ref={checkbox => { if (checkbox) checkbox.indeterminate = Boolean(selected.length && !allSelected); }}
        onChange={event => onChange(event.target.checked ? options : [])}/> Select all</label>
      {matches.map(code => <label key={code}>
        <input type="checkbox" checked={selected.includes(code)} onChange={event => onChange(
          event.target.checked ? [...selected, code] : selected.filter(value => value !== code)
        )}/> {code}
      </label>)}
      {matches.length === 0 && <Status>No matching {label.toLowerCase()}.</Status>}
    </fieldset>}
  </div>;
}

function WeeklyYield({ query, accountId, platform, setPlatform }) {
  const [station, setStation] = useState('FCT');
  const [selectedFacilities, setSelectedFacilities] = useState(reportingFacilities);
  const report = query.data;
  const production = report?.production;
  const facilities = reportingFacilities.filter(code => selectedFacilities.includes(code))
    .map(code => production?.facilities.find(facility => facility.code === code) ?? { code, stations: [] });

  return <section className={styles.yieldTable} aria-label="Production-test yield">
    <header className={styles.yieldHeader}>
      <h2>Production-test yield</h2>
      <div className={styles.yieldHeaderControls}>
        <YieldChecklistPicker label="Facilities" searchLabel="Find facility" options={reportingFacilities}
          selected={selectedFacilities} onChange={setSelectedFacilities}/>
        <label>Station <select value={station} onChange={event => setStation(event.target.value)}>
          <option value={allYieldStations}>All</option>
          {facilityYieldStations.map(code => <option key={code}>{code}</option>)}
        </select></label>
        <label>Platform <select value={platform} onChange={event => setPlatform(event.target.value)}>
          <option value="">All</option>
          {yieldPlatforms.map(name => <option key={name} value={name}>{name}</option>)}
        </select></label>
      </div>
    </header>
    {query.isError && <Status error>{query.error.message}</Status>}
    {production?.heldCohorts > 0 && <Status>{number.format(production.heldCohorts)} cohorts held.</Status>}
    <StationYieldComparison accountId={accountId} station={station} week={report?.weekId} platform={platform}
      pending={query.isPending} unavailable={query.isError || Boolean(report && !production)}
      selectedFacilities={selectedFacilities}/>
    {report && !production && <Status>Production-test yield is unavailable for the selected week.</Status>}
    <YieldStationDetails facilities={facilities} week={report?.weekId}/>
  </section>;
}

const hourlyQueries = new Set([
  'g548-weekly-yield', 'g548-weekly-yield-trend', 'g548-weekly-thermal', 'g548-weekly-failure-analysis',
  'g548-weekly-test-distributions',
]);

export function G548TestReport({ session, period }) {
  const [params, setParams] = useSearchParams();
  const [yieldPlatform, setYieldPlatform] = useState('');
  const isDaily = period === 'daily';
  const title = isDaily ? 'Daily' : 'Weekly';
  const selectionKey = isDaily ? 'date' : 'week';
  const requestedSelection = params.get(selectionKey) || '';
  const reportingWeek = isDaily ? '' : requestedSelection || currentReportingWeek();
  const queryClient = useQueryClient();
  const refreshStatus = useQuery({
    queryKey: ['g548-weekly-refresh-status', session.userId, reportingWeek],
    queryFn: () => api('/api/products/G548/weekly/refresh-status?' + new URLSearchParams({ week: reportingWeek })),
    enabled: !isDaily,
    retry: false,
    refetchInterval: 60_000,
    refetchIntervalInBackground: true,
  });
  const publishedAt = refreshStatus.data?.publishedAt;
  const selection = requestedSelection || (publishedAt ? reportingWeek : '');
  const selectionQuery = isDaily || selection ? '?' + new URLSearchParams({ [selectionKey]: selection }) : '';
  const weeklyEnabled = !isDaily && (Boolean(requestedSelection) || !refreshStatus.isPending);
  useEffect(() => {
    if (isDaily || !publishedAt) return;
    void queryClient.invalidateQueries({
      predicate: ({ queryKey: [name, account] }) => account === session.userId && hourlyQueries.has(name),
    });
  }, [isDaily, publishedAt, queryClient, session.userId]);
  const defaultRefreshSeconds = isDaily ? 300 : 3600;
  const yieldQuery = useQuery({
    queryKey: ['g548-weekly-yield', session.userId, selection, yieldPlatform],
    queryFn: () => api('/api/products/G548/weekly/yield?' + new URLSearchParams({ week: selection, platform: yieldPlatform })),
    enabled: weeklyEnabled,
    staleTime: defaultRefreshSeconds * 1000,
    refetchInterval: defaultRefreshSeconds * 1000,
  });
  const thermalQuery = useQuery({
    queryKey: ['g548-weekly-thermal', session.userId, selection],
    queryFn: () => api('/api/products/G548/weekly/thermal' + selectionQuery),
    enabled: weeklyEnabled,
    staleTime: defaultRefreshSeconds * 1000,
    refetchInterval: defaultRefreshSeconds * 1000,
  });
  const nvlinkArchive = useQuery({
    queryKey: ['g548-weekly-nvlink-archive', session.userId, nvlinkArchiveWeek],
    queryFn: async () => {
      const { archive } = await api('/api/products/G548/weekly/nvlink-cross-site?' +
        new URLSearchParams({ week: nvlinkArchiveWeek }));
      if (!archive) throw new Error('The 18 December NVLink snapshot is unavailable.');
      return archive;
    },
    enabled: !isDaily,
    staleTime: defaultRefreshSeconds * 1000,
  });
  const query = useQuery({
    queryKey: ['g548-' + period + '-test-distributions', session.userId, selection],
    queryFn: () => api('/api/products/G548/' + period + '/test-distributions' + selectionQuery),
    enabled: isDaily || weeklyEnabled,
    staleTime: defaultRefreshSeconds * 1000,
    refetchOnMount: 'always',
    refetchOnWindowFocus: 'always',
    refetchIntervalInBackground: true,
    refetchInterval: result => {
      const interval = (result.state.data?.refreshSeconds ?? defaultRefreshSeconds) * 1000;
      return interval - Date.now() % interval + 500;
    },
  });
  const data = query.data;
  const rows = data?.rows || [];
  const nvlinkRows = rows.filter(row => row.metric === nvlink.key);
  const hasPhysicalLinkData = Boolean(nvlinkArchive.data?.crossSite.rows.length);
  const canConfirmMissing = Boolean(
    data && data.mode !== 'unavailable' && data.cacheStatus !== 'stale' && !query.isError
  );
  const hasComparisonRows = !isDaily && Boolean(data?.comparisonWeek?.rows.length);
  const hasNvlinkFailureLog = Boolean(data?.nvlinkFailureLog || data?.comparisonWeek?.nvlinkFailureLog);
  const latestTestAt = isDaily && rows.reduce((latest, row) => row.latestTestAt > latest ? row.latestTestAt : latest, '');

  return <>
    <p className={styles.crumb}><Link to="/products">My Products</Link> / <Link to={productReportPath('G548')}>G548</Link> / {title}</p>
    <div className={styles.heading}>
      <h1>G548 · {title}</h1>
      <div className={styles.controls}>
        {isDaily
          ? <label>Business date <input type="date" value={selection || data?.date || ''}
            onChange={event => setParams(event.target.value ? { date: event.target.value } : {})}/></label>
          : <ReportingWeekPicker value={selection || yieldQuery.data?.weekId || data?.weekId || ''}
            onChange={week => setParams(week ? { week } : {})}/>}
        {isDaily && <button type="button" onClick={() => setParams({})}>Today</button>}
      </div>
    </div>
    {isDaily ? <section className={styles.yieldTable} aria-label="Daily yield">
      <h2>Daily yield</h2>
      <DataTable headers={['FPY', 'APY', 'LPY']} rows={[[null, null, null]]}/>
    </section> : <WeeklyYield query={yieldQuery} accountId={session.userId} platform={yieldPlatform} setPlatform={setYieldPlatform}/>}
    {period === 'weekly' && <G548FailureAnalysis accountId={session.userId} week={yieldQuery.data?.weekId || selection}
      facilities={reportingFacilities} stations={facilityYieldStations} defaultSource={refreshStatus.data?.failureDefaultSource}/>}
    <section className={styles.measurements}>
      <div className={styles.heading}>
        <h2>Test measurements by facility</h2>
        <div className={styles.controls}>
          {canConfirmMissing && rows.length === 0 && !hasPhysicalLinkData && <span className={styles.missingBadge}>
            {hasComparisonRows ? 'Latest week missing' : 'Missing data'}
          </span>}
          <button type="button" disabled={query.isFetching ||
            (!isDaily && (thermalQuery.isFetching || nvlinkArchive.isFetching))} onClick={() => {
            void query.refetch();
            if (!isDaily) {
              void thermalQuery.refetch();
              void nvlinkArchive.refetch();
            }
          }}>Refresh</button>
        </div>
      </div>
      {query.isPending && <Status>Loading test measurements…</Status>}
      {query.isError && <Status error>{query.error.message}</Status>}
      {data && <>
        {isDaily && <p className={styles.muted}>
          {data.date} · {data.timeZone} · {data.mode === 'live' ? 'Databricks' : data.mode === 'snapshot' ? 'Databricks snapshot' : 'No source available'}
          {data.queriedAt && ' · ' + (data.mode === 'snapshot' ? 'Snapshot saved ' : 'Queried ') + timestamp(data.queriedAt, data.timeZone)}
          {latestTestAt && ' · Latest test ' + timestamp(latestTestAt, data.timeZone)}
          {data.cacheStatus === 'cached' && ' · Cached'}
          {data.cacheStatus === 'stale' && ' · Last successful result'}
        </p>}
        {!isDaily && data.cacheStatus === 'stale' && rows.length > 0 && <Status>Showing last successful result.</Status>}
        {data.mode === 'unavailable' && <Status>Test measurements are unavailable for the selected period.</Status>}
        {isDaily && rows.length > 0 && <p className={styles.muted}>{boxPlotDescription}</p>}
        {data.cacheStatus === 'stale' && rows.length === 0 &&
          <Status>The latest measurements could not be verified.</Status>}
        {isDaily && (canConfirmMissing || rows.length > 0 || hasNvlinkFailureLog) && <div className={styles.charts}>
          <FacilityBoxPlot rows={nvlinkRows} metric={nvlink}
            period={period} canConfirmMissing={canConfirmMissing} businessDate={data.date} facilitiesOnX>
            <NvlinkFailureMeasurements report={data} period={period}/>
          </FacilityBoxPlot>
          <FacilityBoxPlot rows={rows.filter(row => row.metric === thermal.key)} metric={thermal}
            period={period} canConfirmMissing={canConfirmMissing} businessDate={data.date} facilitiesOnX/>
        </div>}
      </>}
      {!isDaily && <div className={styles.charts}>
        <WeeklyNvlinkArchive query={nvlinkArchive}/>
        <WeeklyThermal query={thermalQuery}/>
      </div>}
    </section>
  </>;
}
