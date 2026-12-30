import assert from 'node:assert/strict';
import test from 'node:test';
import { render } from '../../../../../test/render.js';
import { buildWeekChartLayout, nvlinkCrossSiteOptions, thermalConclusion, thermalViolinOptions } from '../TestReport/index.js';
import { currentReportingWeek } from '../TestReport/ReportingWeekPicker/index.js';
import { G548Weekly } from './index.js';

const thermalWeeks = {
  weeks: [46, 47, 48, 49].map(week => ({
    weekId: '2026-W' + week, weekLabel: 'w' + week,
    rows: week === 49 ? [{ metric: 'gpu_offset_max', facility: 'FXHT', samples: 8042, values: [48, 64, 73, 77, 90] }] : [],
  })),
};

const archiveWeek = '2026-W51';
const archivedLinkValues = [1e-10, 1e-9, 1e-9, 2e-9, 3e-9];

function nvlinkArchive(crossSite, station = { weeks: [] }) {
  return {
    crossSite,
    station,
    sourceCutoff: '2026-12-18T04:56:27Z',
    distributions: { weekId: archiveWeek, weekLabel: 'w51', mode: 'snapshot', timeZone: 'Asia/Shanghai', rows: [] },
  };
}

test('G548 Weekly shows production-test yield by facility before test measurements', () => {
  const session = { userId: 'analyst' };
  const failureKey = 'test:["435","Ist_test_setting_burst"]';
  const evidence = { runUid: 'a'.repeat(64), testUid: 'b'.repeat(64) };
  const facilityCodes = ['FXHC', 'FXG', 'WIN2', 'FXHT', 'WIDT'];
  const data = {
    startDate: '2026-11-30', endDate: '2026-12-06', weekId: '2026-W49', weekLabel: 'w49', mode: 'snapshot', timeZone: 'Asia/Shanghai',
    queriedAt: '2026-12-07T07:00:00Z',
    rows: [{ metric: 'thermal', facility: 'FXHT', samples: 8042, values: [48, 64, 73, 77, 90] }],
    comparisonWeek: { weekId: '2026-W48', weekLabel: 'w48', mode: 'snapshot', rows: [] },
  };
  const yieldReport = {
    weekId: '2026-W49', asOf: '2026-12-06', timeZone: 'UTC',
    production: {
      mode: 'snapshot', queriedAt: data.queriedAt, heldCohorts: 0,
      facilities: [
        { code: 'FXHC', stations: [{
          station: 'FCT', stationTypes: 'FUNCTIONAL TEST', skus: '900-2G548-0081-000',
          cohorts: 2, inputs: 2355, firstFailures: 723, adjustedFailures: 425, finalFailures: 151,
          fpy: 1632 / 2355, apy: 1930 / 2355, lpy: 2204 / 2355,
        }, {
          station: 'FPF', stationTypes: 'FUNCTIONAL TEST', skus: '900-2G548-0081-000',
          cohorts: 2, inputs: 100, firstFailures: 10, adjustedFailures: 5, finalFailures: 5,
          fpy: 0.9, apy: 0.95, lpy: 0.95,
        }, {
          station: 'CORNER BONDING', cohorts: 1, inputs: 10,
          firstFailures: 0, adjustedFailures: 0, finalFailures: 0, fpy: 1, apy: 1, lpy: 1,
        }] },
        { code: 'FXG', stations: [] },
        { code: 'WIN2', stations: ['FCT', 'CORNER BONDING', '690_PACKING'].map((station, index) => ({
          station, cohorts: 1, inputs: 25 - index, firstFailures: 0, adjustedFailures: 0, finalFailures: 0,
          fpy: 1, apy: 1, lpy: 1,
        })) },
      ],
    },
    planning: { mode: 'snapshot', queriedAt: data.queriedAt, rows: [] },
  };
  const markup = render(<G548Weekly session={session}/>, {
    queries: [
      [['g548-weekly-test-distributions', session.userId, ''], data],
      [['g548-weekly-yield', session.userId, '', ''], yieldReport],
      [['g548-weekly-failure-analysis', session.userId, '2026-W49', 'test', 'final', '', '', '', '', 'test', 'facility', '', '', '', false, 1], {
        available: true,
        sourceTable: 'TeslaProduct.G548_testInfo',
        weekIds: [42, 43, 44, 45, 46, 47, 48, 49].map(week => '2026-W' + week),
        points: [{ weekId: '2026-W49', facility: 'FXHC', attempts: 2355, failures: 151, unclassified: 0 }],
        pareto: { totalFailures: 151, items: [{ key: failureKey, label: '435 · Ist_test_setting_burst', failures: 151, cumulativeShare: 1 }] },
        heatmap: facilityCodes.map(facility => ({ facility, cells: [{ key: failureKey,
          attempts: facility === 'FXHC' ? 2355 : facility === 'FXG' ? 50 : 0, failures: facility === 'FXHC' ? 151 : 0 }] })),
        stations: ['FCT'], programs: ['mathslink.js'], tests: ['Ist_test_setting_burst'],
        errors: [{ facility: 'FXHC', station: 'FCT', code: 'ERR100', description: 'Link check',
          attempts: 2355, failures: 12, testNumber: '435', testName: 'Ist_test_setting_burst',
          partNumber: '900-2G548-0081-000', program: 'mathslink.js', evidence }],
        errorCount: 1, page: 1, pageCount: 1,
      }],
      [['g548-weekly-yield-trend', session.userId, '2026-W49', 'FCT', ''], {
        weeks: [42, 43, 44, 45, 46, 47, 48, 49].map(week => ({
          weekId: '2026-W' + week, weekLabel: 'w' + week,
          rows: week >= 48 ? [{
            ...yieldReport.production.facilities[0].stations[0], facility: 'FXHC',
            ...(week === 48 && { adjustedFailures: 98, apy: 2257 / 2355, finalFailures: 94, lpy: 2261 / 2355 }),
          }] : [],
        })),
      }],
      [['g548-weekly-thermal', session.userId, ''], thermalWeeks],
    ],
  });

  assert.match(markup, /^<div data-report-layout="wide">/);
  assert.match(markup, /role="region" aria-label="Weekly yield by facility"/);
  assert.ok(markup.indexOf('Production-test yield') < markup.indexOf('Failure analysis'));
  assert.ok(markup.indexOf('Failure analysis') < markup.indexOf('Test measurements by facility'));
  const failure = markup.slice(markup.indexOf('aria-label="Failure analysis"'), markup.indexOf('Test measurements by facility'));
  assert.match(failure, /aria-pressed="false">Same station across facilities<[/]button>/);
  assert.match(failure, /aria-pressed="false">Same facility across stations<[/]button>/);
  const stationOptions = failure.match(/All eight stations<[/]option>(.*?)<[/]select>/)[1];
  assert.deepEqual([...stationOptions.matchAll(/<option>([^<]+)<[/]option>/g)].map(([, station]) => station),
    ['AST', 'FLA', 'FCT', 'FC2', 'IOT', 'IST', 'FPF', 'NVL']);
  assert.deepEqual([...failure.matchAll(/<h3>([^<]+)<[/]h3>/g)].map(([, heading]) => heading),
    ['Failure Pareto', 'Failure concentration heatmap', 'Weekly failure trend', 'Failure evidence']);
  assert.match(failure, /role="img" aria-label="Ranked failures and cumulative share"/);
  const heatmap = failure.match(/aria-label="Failures by item and facility">(.*?)<[/]table>/)[1];
  assert.deepEqual([...heatmap.matchAll(/<th scope="col">([A-Z0-9]+)<[/]th>/g)].map(([, code]) => code), facilityCodes);
  assert.match(heatmap, /aria-label="FXG · 435 · Ist_test_setting_burst · 0 of 50 classified"[^>]*>0<[/]button>/);
  assert.match(heatmap, /title="FXHT · 435 · Ist_test_setting_burst · No classified records"><span aria-label="No classified records">—<[/]span>/);
  assert.ok(failure.includes(`/products/G548/runs/${evidence.runUid}?test=${evidence.testUid}&amp;from=failure&amp;week=2026-W49`));
  assert.match(markup, /2026-W42–2026-W49 · UTC/);
  assert.match(markup, /<td>FXHT<\/td><td>No records<\/td>/);
  assert.match(markup, /<td>ERR100<\/td>/);
  assert.match(markup, /<th scope="col">Test number<\/th>/);
  assert.match(markup, /<td>435<\/td><td>Ist_test_setting_burst<\/td>/);
  assert.match(markup, /<td>0\.51%<\/td>/);
  assert.doesNotMatch(markup, /Capacity Planning yield/);
  assert.match(markup, /<button[^>]*aria-expanded="false"[^>]*>Facilities · 5 of 5/);
  const trends = markup.slice(markup.indexOf('aria-label="Station yield comparison"'), markup.indexOf('aria-label="Station details"'));
  assert.doesNotMatch(trends, /<details|<summary/);
  assert.deepEqual([...trends.matchAll(/<h3>([A-Z0-9]+) Build Week<[/]h3>/g)].map(([, code]) => code), facilityCodes);
  for (const code of facilityCodes) {
    assert.match(trends, new RegExp('role="img" aria-label="' + code + ' FCT weekly yield, FPY, APY, LPY and inputs"'));
  }

  const detail = markup.slice(markup.indexOf('aria-label="Station details"'), markup.indexOf('Test measurements by facility'));
  const stationPanels = [...detail.matchAll(/<details[^>]*aria-label="([A-Z0-9]+) station yield"([^>]*)>(.*?)<[/]details>/g)];
  assert.deepEqual(stationPanels.map(([, code]) => code), facilityCodes);
  assert.deepEqual(stationPanels.filter(([, , attributes]) => attributes.includes(' open=""'))
    .map(([, code]) => code), ['FXHC', 'WIN2']);
  for (const [, code, , panel] of stationPanels) {
    assert.ok(panel.startsWith('<summary>' + code + '</summary>'));
    const expected = code === 'WIN2' ? ['FCT', 'CORNER BONDING', '690_PACKING'] : ['AST', 'FLA', 'FCT', 'FC2', 'IOT', 'IST', 'FPF', 'NVL'];
    assert.ok(panel.includes('Stations · ' + expected.length + ' of ' + expected.length));
    assert.equal(panel.includes('role="img" aria-label="' + code + ' FPY, APY and LPY by station, test inputs"'),
      code === 'FXHC' || code === 'WIN2');
    const stationRows = [...panel.matchAll(/<tr><td>([^<]+)<[/]td>/g)];
    assert.deepEqual(stationRows.map(([, station]) => station), expected);
    assert.deepEqual([...panel.matchAll(/<th scope="col">([^<]+)<[/]th>/g)].map(([, column]) => column),
      ['Station', 'Inputs', 'FPY', 'APY', 'LPY']);
    if (code !== 'WIN2') {
      assert.match(panel, /<td>AST<[/]td><td>N\/D<[/]td>/);
      assert.doesNotMatch(panel, /CORNER BONDING/);
      assert.doesNotMatch(panel, /LPY target <select>/);
    } else {
      assert.match(panel, /All 3 stations met the 95% LPY target\./);
      assert.match(panel, /LPY target <select><option value="all" selected="">All stations<[/]option><option value="met">Met target<[/]option><option value="below">Below target<[/]option>/);
    }
  }

  const legend = trends.match(/aria-label="Weekly yield legend"[^>]*>(.*?)<[/]div>/)[1];
  assert.deepEqual([...legend.matchAll(/<button[^>]*aria-pressed="true"[^>]*><span[^>]*><[/]span>([^<]+)<[/]button>/g)]
    .map(([, name]) => name), ['Volume', 'FPY', 'APY', 'LPY', 'Target 95%']);
  assert.match(detail, /<td>FCT<\/td><td>2,355<\/td>/);
  assert.match(markup, /69.30%<\/span><\/td><td><span>81.95%<\/span><\/td><td><span[^>]*title="Below 95% LPY target"[^>]*>93.59%<\/span><\/td>/);
  assert.match(markup, /90.00%<\/span><\/td><td><span>95.00%<\/span><\/td><td><span>95.00%<\/span><\/td>/);
  assert.equal((markup.match(/title="Below 95% LPY target"/g) || []).length, 2);
  assert.match(trends, /title="Below 95% reference"[^>]*>69\.30%<[/]span>/);
  assert.match(trends, /title="Below 95% reference"[^>]*>81\.95%<[/]span>/);
  assert.doesNotMatch(detail, /title="Below 95% reference"/);
  assert.match(trends, /title="Above 95% reference"[^>]*>95\.84%<[/]span>/);
  assert.match(trends, /title="Above 95% LPY target"[^>]*>96\.01%<[/]span>/);
  assert.doesNotMatch(markup, /<p[^>]*>95% LPY target|>!<\/span>/);
  assert.match(markup, /<input[^>]+type="week"[^>]+value="2026-W49"/);
  assert.doesNotMatch(markup, /Latest complete week/);
  assert.match(markup, /<th scope="col">FPY<\/th><th scope="col">APY<\/th><th scope="col">LPY<\/th>/);
  assert.doesNotMatch(markup, /NVPT mass-production cohorts|699 and 900 SKUs|Snapshot saved|Databricks snapshot|Box: Q1/);
  assert.doesNotMatch(markup, /2026-11-30 to 2026-12-06/);
  assert.match(markup, /<td>w49<[/]td><td>FXHT<[/]td><td>GPU Offset Max<[/]td><td>8,042<[/]td>/);
  assert.match(markup, /Loading NVLink snapshot/);
  assert.doesNotMatch(markup, /aria-label="NVLink two-week comparison"/);
});

test('An archived NVLink measurement remains visible when it is only present in the previous week', () => {
  const session = { userId: 'analyst' };
  const distribution = (metric, facility, samples, values) => ({ metric, facility, samples, values });
  const data = {
    startDate: '2026-11-30', endDate: '2026-12-06', weekId: '2026-W49', weekLabel: 'w49', mode: 'snapshot', timeZone: 'Asia/Shanghai',
    rows: [distribution('thermal', 'FXHT', 8042, [48, 64, 73, 77, 90])],
    comparisonWeek: {
      startDate: '2026-11-23', endDate: '2026-11-29', weekId: '2026-W48', weekLabel: 'w48', mode: 'snapshot',
      rows: [
        distribution('thermal', 'FXG', 720, [50, 65, 72, 76, 82]),
      ],
    },
  };
  const emptyLinks = { weekId: archiveWeek, rows: [], weeks: [], coverage: [], outsideLinks: [] };
  const archive = nvlinkArchive(emptyLinks);
  archive.distributions.comparisonWeek = {
    weekId: '2026-W50', weekLabel: 'w50', mode: 'snapshot',
    rows: [distribution('nvlink', 'FXG', 9, [0, 0, 0, 1e-8, 2e-8])],
  };
  const markup = render(<G548Weekly session={session}/>, {
    queries: [
      [['g548-weekly-test-distributions', session.userId, ''], data],
      [['g548-weekly-thermal', session.userId, ''], thermalWeeks],
      [['g548-weekly-nvlink-archive', session.userId, archiveWeek], archive],
    ],
  });

  assert.match(markup, /role="img" aria-label="Four-week Thermal violin and box plots by facility in degrees Celsius"/);
  assert.match(markup, /Temperature distribution \(°C\)/);
  assert.doesNotMatch(markup, /Heatmap|Thermal chart type|Median temperature/);
  assert.match(markup, /Copy four-week Thermal violin plot image/);
  assert.match(markup, /aria-expanded="false" aria-controls="[^"]+">Interpretation<[/]button>/);
  assert.match(markup, /<section id="[^"]+" hidden=""[^>]*aria-label="Thermal report interpretation"/);
  assert.doesNotMatch(markup, /W49 conclusion/);
  assert.doesNotMatch(markup, />Output<[/]button>/);


  assert.match(markup, /View temperature statistics/);
  assert.match(markup, /fewer than 30 samples are left blank in the chart/);
  const thermal = markup.slice(markup.indexOf('aria-label="Four-week Thermal by facility"'));
  const sites = thermal.match(/aria-label="Thermal sites"[^>]*>(.*?)<[\/]div>/)[1];
  assert.deepEqual([...sites.matchAll(/background-color:(#[0-9a-f]{6})/g)].map(([, color]) => color),
    ['#b4232b', '#c89200', '#3466a3', '#357a45', '#7948a8']);
  assert.deepEqual([...sites.matchAll(/aria-pressed="true"[^>]*><span[^>]*><[\/]span>([^<]+)<[\/]button>/g)]
    .map(([, site]) => site), ['FXHC', 'FXG', 'WIN2', 'FXHT', 'WIDT']);

  assert.deepEqual([...thermal.matchAll(/<th scope="col">([^<]+)<[\/]th>/g)].map(([, name]) => name),
    ['Week', 'Facility', 'Sensor', 'Samples', 'Minimum', 'Q1', 'Median', 'Q3', 'Maximum']);
  assert.match(markup, /<dt>w50<\/dt>/);
  assert.match(markup, /<dt>w51<\/dt>/);
  assert.doesNotMatch(markup, /2026-11-23 to 2026-11-29/);
  assert.match(markup, /9 measurements/);
  assert.match(markup, /Copy NVLink two-week box plot image/);
  assert.doesNotMatch(markup, /aria-label="Copy NVLink box plot image"/);
  assert.match(markup, /aria-label="Export four-week Thermal temperatures as CSV"/);
  assert.match(markup, /aria-label="Export NVLink comparison box plot values as CSV"/);
  const exports = markup.match(/<button [^>]*>Export CSV<\/button>/g) ?? [];
  assert.equal(exports.filter(button => !button.includes('disabled=')).length, 2);
});

test('Weekly Thermal interpretation formats the selected data and includes only available stage evidence', () => {
  const readings = new Map([
    ['FXG/gpu_offset_max', { facility: 'FXG', samples: 40, values: [50, 70, 83, 90, 106],
      histogram: [[83, 36], [100, 4]], stages: [{ name: 'FCT:THERMALTEST_624', samples: 40, highSamples: 4 }] }],
    ['FXHC/gpu_offset_max', { facility: 'FXHC', samples: 50, values: [58, 73, 85, 90, 100] }],
    ['WIN2/gpu_offset_max', { facility: 'WIN2', samples: 29, values: [52, 88, 91, 96, 108], histogram: [[108, 29]] }],
  ]);
  const conclusion = thermalConclusion(readings);
  assert.match(conclusion, /90 GPU Offset Max readings across 2 facilities/);
  assert.match(conclusion, /spanned 2 °C, from 83 °C at FXG to 85 °C at FXHC/);
  assert.match(conclusion, /Among facilities with temperature bins, FXG recorded 4 of 40 readings \(10\.00%\)/);
  assert.match(conclusion, /FCT:THERMALTEST_624 contributed 4/);
  assert.doesNotMatch(conclusion, /WIN2/);
  assert.match(thermalConclusion(new Map()), /30-sample minimum/);
  const singleSite = thermalConclusion(readings, ['FXG']);
  assert.match(singleSite, /50 GPU Offset Max readings across 1 facility/);
  assert.doesNotMatch(singleSite, /FXG|THERMALTEST/);
  assert.match(thermalConclusion(readings, ['FXHC', 'FXG', 'WIN2', 'FXHT', 'WIDT']), /Select a site/);
});

test('Weekly Thermal groups the original five-number values into three plots with a shared site palette', () => {
  const facilities = ['FXHC', 'FXG', 'WIN2', 'FXHT', 'WIDT'];
  const values = [48, 64, 73, 77, 90];
  const plotted = { samples: 30, values, histogram: [[48, 1], [72, 20], [77, 8], [90, 1]] };
  const sparse = { samples: 29, values };
  const weeks = thermalWeeks.weeks;
  const readings = [new Map([
    ['FXHC/gpu_offset_max', plotted], ['FXG/gpu_offset_max', sparse],
    ['FXHT/gpu_avg_max', { samples: 30, values }], ['WIN2/mem_max', plotted],
  ]), new Map(), new Map(), new Map()];

  const plot = thermalViolinOptions(weeks, readings);
  const hidden = thermalViolinOptions(weeks, readings, ['FXHC']);
  assert.ok(hidden.series.filter(series => series.name === 'FXHC').every(series => series.data.length === 0));
  assert.equal(hidden.title[0].text, 'GPU Offset Max  (n=0)');
  assert.equal(hidden.legend.selected.FXHC, false);
  assert.equal(plot.grid.length, 3);
  assert.deepEqual(plot.title.map(title => title.text),
    ['GPU Offset Max  (n=30)', 'GPU Avg Max  (n=30)', 'MEM Max  (n=30)', 'Site']);
  assert.deepEqual(plot.legend.data.map(entry => entry.name), facilities);
  assert.deepEqual(plot.xAxis.map(axis => axis.data), Array(3).fill(['w46', 'w47', 'w48', 'w49']));
  const presentation = thermalViolinOptions(weeks, readings, [], 3500);
  assert.ok(presentation.xAxis.every(axis => axis.axisLabel.fontSize > plot.xAxis[0].axisLabel.fontSize));
  assert.ok(plot.xAxis.every(axis => axis.splitArea.areaStyle.color.includes('#cfd7de')
    && axis.splitLine.lineStyle.width > 1));
  assert.deepEqual(plot.yAxis.map(axis => axis.name), Array(3).fill('Temperature (°C)'));
  assert.equal(plot.series.length, 15);
  for (const index of [0, 1, 2]) {
    const series = plot.series.filter(series => series.xAxisIndex === index);
    assert.deepEqual(series.map(series => series.name), facilities);
    assert.deepEqual(series.map(series => series.itemStyle.color),
      plot.legend.data.map(entry => entry.itemStyle.color));
    assert.equal(new Set(series.map(series => series.itemStyle.color)).size, 5);
    assert.ok(series.every(series => series.type === 'custom' && series.yAxisIndex === index));
  }
  assert.deepEqual(plot.series[8].data[0].density, []);
  const first = plot.series[0].data[0];
  assert.equal(first.reading.values, values);
  const medianLine = plot.series[0].renderItem({ dataIndex: 0 }, {
    size: () => [100, 0],
    coord: ([week, temperature]) => [week * 100, 100 - temperature],
  }).children.at(-1);
  assert.equal(medianLine.shape.y1, 100 - values[2]);
  assert.equal(medianLine.style.stroke, plot.series[0].itemStyle.color);
  assert.equal(medianLine.style.lineDash, undefined);
  assert.deepEqual(first.value, [0, ...values]);
  assert.equal(Math.max(...first.density.map(([, width]) => width)), 1);
  const [peakTemperature] = first.density.find(([, width]) => width === 1);
  assert.ok(peakTemperature >= 72 && peakTemperature < 77);
  assert.deepEqual(plot.series[1].data, []);
  assert.equal(plot.series[0].data.length, 1);
  assert.match(plot.tooltip.formatter({ seriesName: 'FXHC', data: first }),
    /w46 · FXHC · GPU Offset Max[\s\S]+Median: 73 °C/);
});

test('Weekly yield fits every week and labels volumes above bars at narrow and presentation widths', () => {
  const labels = ['W46', 'W47', 'W48', 'W49', 'W50', 'W51', 'W52', 'W53'];
  const volumes = [12430, 726, 0, null, 10082, 24877, 6147, 5984];
  const narrow = buildWeekChartLayout(174, 260, labels, volumes, 24877);
  const wide = buildWeekChartLayout(690, 540, labels, volumes, 24877);
  for (const { axes, volumeLabel } of [narrow, wide]) {
    assert.deepEqual(axes.xAxis[1].data, labels);
    assert.equal(axes.xAxis[1].axisLabel.interval, 0);
    assert.equal(axes.xAxis[1].axisLabel.hideOverlap, false);
    assert.equal(axes.xAxis[0].axisLine.show, false);
    assert.equal(axes.yAxis[0].max, 1);
    assert.equal(axes.yAxis[0].splitLine.show, false);
    assert.equal(volumeLabel.position, 'top');
    assert.equal(volumeLabel.rotate, 0);
    assert.equal(volumeLabel.formatter({ value: 12430 }), '12,430');
    assert.equal(volumeLabel.formatter({ value: 0 }), '0');
    assert.equal(volumeLabel.formatter({ value: null }), '');
    assert.equal(axes.yAxis[1].axisLabel.formatter(24877), '24,877');
  }
  assert.ok(narrow.axes.xAxis[1].axisLabel.rotate > 0);
  assert.equal(wide.axes.xAxis[1].axisLabel.rotate, 0);
  assert.equal(narrow.volumeLabel.show, false);
  assert.equal(wide.volumeLabel.show, true);
  assert.equal(narrow.volumeMarks.label.rotate, 0);
  assert.deepEqual(narrow.volumeMarks.data.map(mark => mark.displayValue),
    ['12,430', '726', '0', 'N/D', '10,082', '24,877', '6,147', '5,984']);
  assert.ok(narrow.volumeMarks.data[1].label.distance > narrow.volumeMarks.data[0].label.distance);
  assert.equal(narrow.volumeGuides.data.length, 7);
  assert.deepEqual(wide.volumeMarks.data, [{ coord: ['W49', 0] }]);
  assert.ok(wide.volumeLabel.fontSize > narrow.volumeLabel.fontSize);
});

test('G548 Build Week aligns charts and weekly value columns, including missing facilities', () => {
  const session = { userId: 'analyst' };
  const sample = {
    stationTypes: 'FUNCTIONAL TEST', skus: '900-2G548-0081-000',
    cohorts: 1, inputs: 100, firstFailures: 10, adjustedFailures: 5, finalFailures: 5,
    fpy: .9, apy: .95, lpy: .95,
  };
  const facilities = ['FXHC', 'WIN2'].map((code, index) => ({
    code,
    stations: [
      { ...sample, station: 'FCT' }, { ...sample, station: 'FPF' },
      ...(index === 0 ? [{ ...sample, station: 'IST' }] : [
        { ...sample, station: 'CORNER BONDING', adjustedFailures: 6, finalFailures: 6, apy: .94, lpy: .94 },
        { ...sample, station: 'ICT', lpy: null },
      ]),
    ],
  }));
  const markup = render(<G548Weekly session={session}/>, {
    queries: [[['g548-weekly-yield', session.userId, '', ''], {
      weekId: '2026-W49', timeZone: 'UTC',
      production: { mode: 'snapshot', queriedAt: '2026-12-09T08:00:00Z', facilities },
    }], [['g548-weekly-yield-trend', session.userId, '2026-W49', 'FCT', ''], {
      weeks: [42, 43, 44, 45, 46, 47, 48, 49].map(week => ({
        weekId: '2026-W' + week, weekLabel: 'w' + week,
        rows: week === 42
          ? [{ ...sample, facility: 'FXHC', station: 'FCT' }]
          : [{ ...sample, facility: 'WIN2', station: 'FCT' }],
      })),
    }]],
  });

  const yieldMarkup = markup.slice(0, markup.indexOf('aria-label="Failure analysis"'));
  assert.match(yieldMarkup, /2 of 4 stations met the 95% LPY target · 1 below target · 1 N\/D/);
  assert.match(yieldMarkup, /<option value="ALL">All<[/]option>/);
  assert.match(yieldMarkup, /Platform <select><option value="" selected="">All<[/]option><option value="GB200">GB200<[/]option><option value="GB300">GB300<[/]option><[/]select>/);
  assert.deepEqual([...yieldMarkup.matchAll(/<option(?: selected="")?>([A-Z0-9]+)<[/]option>/g)].map(([, code]) => code),
    ['AST', 'FLA', 'FCT', 'FC2', 'IOT', 'IST', 'FPF', 'NVL']);

  const panels = [...markup.matchAll(/<section[^>]*aria-label="([A-Z0-9]+) Build Week"[^>]*>(.*?)<[/]section>/g)];
  assert.deepEqual(panels.map(([, code]) => code), ['FXHC', 'FXG', 'WIN2', 'FXHT', 'WIDT']);
  for (const [, code, panel] of panels) {
    assert.ok(panel.indexOf('role="img"') < panel.indexOf('weekly yield values'));
    assert.deepEqual([...panel.matchAll(/<th[^>]*scope="col"[^>]*>(W\d+)<[/]th>/g)].map(([, label]) => label),
      ['W42', 'W43', 'W44', 'W45', 'W46', 'W47', 'W48', 'W49']);
    assert.deepEqual([...panel.matchAll(/<th scope="row">([^<]+)<[/]th>/g)].map(([, label]) => label),
      ['Volume', 'FPY', 'APY', 'LPY']);
    if (code === 'FXHC' || code === 'WIN2') {
      assert.match(panel, /<td[^>]*>100<[/]td>/);
    } else {
      assert.match(panel, /<p[^>]*title="No yield records"[^>]*>N\/D<[/]p>/);
      assert.match(panel, /<td[^>]*title="No yield records"[^>]*>N\/D<[/]td>/);
      assert.doesNotMatch(panel, /<td[^>]*>0<[/]td>/);
    }
  }
});

test('NVLink cross-site boxes align verified Link numbers with the correct GPU and site', () => {
  const first = { facility: 'FXHC', gpu: 0, link: 0, metric: 'lane0', samples: 4,
    values: [0, 1e-10, 2e-10, 3e-10, 4e-10], recordedLimits: [5e-6],
    samplesWithLimit: 4, aboveRecordedLimit: 0 };
  const last = { facility: 'WIN2', gpu: 1, link: 17, metric: 'total', samples: 2,
    values: [1e-8, 2e-8, 3e-8, 4e-8, 5e-8] };
  const chart = nvlinkCrossSiteOptions([first, last], ['FXHC', 'WIN2']);
  assert.equal(chart.grid.length, 6);
  assert.deepEqual(chart.title.slice(0, 2).map(title => title.text), ['GPU 0', 'GPU 1']);
  assert.ok(chart.xAxis.every(axis => axis.data.length === 18 && axis.data[0] === '0' && axis.data[17] === '17'));
  const left = chart.series.find(series => series.xAxisIndex === 0 && series.name === 'FXHC');
  const right = chart.series.find(series => series.xAxisIndex === 5 && series.name === 'WIN2');
  assert.equal(left.data[0].reading, first);
  assert.equal(left.markLine.data[0].yAxis, Math.log10(5e-7));
  assert.equal(chart.series.find(series => series.xAxisIndex === 2).markLine.data[0].yAxis, Math.log10(5e-7));
  assert.match(chart.title[2].text, /Target 5E-7/);
  assert.match(chart.tooltip.formatter({ data: left.data[0] }), /Final log limit: 5\.00e-6/);
  assert.equal(right.markLine, undefined);
  assert.match(chart.tooltip.formatter({ data: left.data[0] }), /Above recorded limit: 0 \/ 4/);
  assert.equal(chart.yAxis[0].axisLabel.formatter(left.data[0].value[0]), '0');
  assert.deepEqual(left.data[1], ['-', '-', '-', '-', '-']);
  assert.equal(right.data[17].reading, last);
});

test('four-week NVLink comparison uses supplier colors and a shared measured BER scale', () => {
  const umt = { supplier: 'UMT', weekId: '2026-W47', gpu: 0, link: 0, metric: 'lane0', samples: 1,
    values: [1e-12, 1e-12, 1e-12, 1e-12, 1e-12] };
  const vgt = { supplier: 'VGT', weekId: '2026-W48', gpu: 0, link: 0, metric: 'lane0', samples: 2,
    values: [1e-10, 2e-10, 8e-10, 1e-8, 1e-7], recordedLimits: [5e-6],
    samplesWithLimit: 2, aboveRecordedLimit: 0 };
  const final = { ...umt, weekId: '2026-W50', gpu: 1, link: 17, metric: 'total',
    recordedLimits: [5e-6], samplesWithLimit: 1, aboveRecordedLimit: 0 };
  const weekIds = ['2026-W47', '2026-W48', '2026-W49', '2026-W50'];
  const options = { groupKey: 'supplier', scaleRows: [umt, vgt, final], weekIds };
  const first = nvlinkCrossSiteOptions([umt, vgt, final], ['UMT', 'VGT'], options);
  const second = nvlinkCrossSiteOptions([vgt], ['VGT'], options);
  assert.deepEqual(first.yAxis.map(axis => [axis.min, axis.max]), second.yAxis.map(axis => [axis.min, axis.max]));
  assert.deepEqual(first.legend.data.map(({ name, itemStyle }) => [name, itemStyle.color]),
    [['UMT', '#2564a7'], ['VGT', '#b42335']]);
  assert.deepEqual(first.series.slice(0, 2).map(({ name, itemStyle }) => [name, itemStyle.color, itemStyle.borderColor]),
    [['UMT', '#2564a799', '#2564a7'], ['VGT', '#b4233599', '#b42335']]);
  const site = { ...umt, facility: 'FXG' };
  const facilityChart = nvlinkCrossSiteOptions([site], ['FXG'], { weekIds });
  assert.equal(facilityChart.series[0].itemStyle.color, '#c8920099');
  assert.equal(first.series[0].data[0].reading, umt);
  assert.equal(first.grid.length, 6);
  assert.equal(first.xAxis[0].data.length, 72);
  assert.deepEqual(first.xAxis[0].data.slice(0, 8),
    ['0/2026-W47', '0/2026-W48', '0/2026-W49', '0/2026-W50',
      '1/2026-W47', '1/2026-W48', '1/2026-W49', '1/2026-W50']);
  assert.deepEqual(first.xAxis[6].data, Array.from({ length: 18 }, (_, link) => String(link)));
  assert.deepEqual(first.series[0].data[2], ['-', '-', '-', '-', '-']);
  assert.equal(first.series[1].data[1].reading, vgt);
  assert.equal(first.series.find(series => series.xAxisIndex === 5 && series.name === 'UMT').data[71].reading, final);
  assert.equal(first.series.find(series => series.xAxisIndex === 5).markLine.data[0].yAxis, Math.log10(5e-6));
  assert.equal(first.series[0].markLine.data[0].yAxis, Math.log10(5e-7));
  assert.match(first.tooltip.formatter({ data: first.series[1].data[1] }), /^2026-W48 · VGT · GPU 0 · Link 0/);
});

test('Weekly opens the current reporting week with the December 18 NVLink charts', () => {
  const session = { userId: 'analyst' };
  const week = currentReportingWeek();
  const rows = [{ facility: 'FXHC', outcome: 'PASS', gpu: 0, link: 0, metric: 'lane0',
    samples: 13, values: archivedLinkValues }];
  const crossSite = {
    weekId: archiveWeek, outsideLinks: [18, 19],
    coverage: [{ facility: 'FXHC', outcome: 'PASS', archives: 13 }],
    rows,
    weeks: ['2026-W48', '2026-W49', '2026-W50', archiveWeek].map(weekId => ({ weekId, rows, coverage: [] })),
  };
  const markup = render(<G548Weekly session={session}/>, {
    queries: [
      [['g548-weekly-refresh-status', session.userId, week], { publishedAt: '2026-12-30T07:49:26Z' }],
      [['g548-weekly-test-distributions', session.userId, week], { weekId: week, mode: 'snapshot', rows: [] }],
      [['g548-weekly-nvlink-archive', session.userId, archiveWeek], nvlinkArchive(crossSite)],
    ],
  });
  assert.match(markup, new RegExp('<input[^>]+type="week"[^>]+value="' + week + '"'));
  assert.match(markup, /NVLink snapshot · 2026-W51 · 18 Dec 2026, 12:56:27/);
  assert.match(markup, /13 matched station archives/);
  assert.match(markup, /Archive also contains Link 18, Link 19/);
  assert.match(markup, /aria-label="Cross-site NVLink sites".*aria-label="Cross-site NVLink BER by physical link, GPU 0 left and GPU 1 right"/);
  assert.match(markup, /aria-label="Four-week NVLink sites".*aria-label="Four-week NVLink BER by physical link, GPU 0 left and GPU 1 right"/);
  assert.match(markup, /aria-pressed="true">Cross-site<[/]button>/);
  assert.match(markup, /aria-label="Copy four-week NVLink BER image">Copy image<[/]button>/);
  assert.doesNotMatch(markup, /aria-pressed="true">Station BER|Missing data/);
});

test('The restored station BER view shows archived Pass data and its verified run count', () => {
  const session = { userId: 'analyst' };
  const empty = { weekId: archiveWeek, rows: [], coverage: [], outsideLinks: [] };
  const station = {
    weeks: [
      { weekId: '2026-W50', weekLabel: 'w50', rows: [
        { facility: 'FXHC', outcome: 'PASS', stationRuns: 72, samples: 0 },
      ] },
      { weekId: archiveWeek, weekLabel: 'w51', rows: [
        { facility: 'FXG', outcome: 'PASS', stationRuns: 120, archivedRuns: 1, samples: 4, values: archivedLinkValues },
        { facility: 'FXG', outcome: 'FAIL', stationRuns: 12, samples: 36, values: archivedLinkValues },
        { facility: 'FXHT3SVC', outcome: 'PASS', stationRuns: 90, samples: 50, values: archivedLinkValues },
      ] },
    ],
  };
  const markup = render(<G548Weekly session={session}/>, {
    queries: [[['g548-weekly-nvlink-archive', session.userId, archiveWeek],
      nvlinkArchive({ ...empty, weeks: [empty] }, station)]],
  });
  assert.match(markup, /<details[^>]*><summary>Four-week NVLink summary<[/]summary>/);
  const lane = markup.slice(markup.indexOf('aria-label="NVLink lane BER by facility"'));
  assert.match(lane, /aria-pressed="true">Pass<[/]button>/);
  assert.match(lane, /4 measurements · 1 facilities/);
  assert.match(lane, /Verified archived runs/);
  assert.match(lane, /<td>w51<[/]td><td>FXG<[/]td><td>120<[/]td><td>1<[/]td><td>4<[/]td>/);
  assert.match(lane, /Export NVLink lane BER by facility comparison box plot values as CSV/);
  assert.doesNotMatch(markup, /FXHT3SVC|36 measurements/);
});

test('The Weekly calendar and Thermal still follow the selected week while NVLink shows the archived week', () => {
  const session = { userId: 'analyst' };
  const selected = '2026-W53';
  const empty = { weekId: archiveWeek, rows: [], coverage: [], outsideLinks: [] };
  const markup = render(<G548Weekly session={session}/>, {
    url: '/workspace/products/G548/weekly?week=' + selected,
    queries: [
      [['g548-weekly-test-distributions', session.userId, selected], { weekId: selected, mode: 'snapshot', rows: [] }],
      [['g548-weekly-thermal', session.userId, selected], { weeks: [{
        weekId: selected, weekLabel: 'w53',
        rows: [{ metric: 'gpu_offset_max', facility: 'FXHC', samples: 120, values: [41, 61, 71, 82, 91] }],
      }] }],
      [['g548-weekly-nvlink-archive', session.userId, archiveWeek],
        nvlinkArchive({ ...empty, weeks: [empty] })],
    ],
  });
  assert.match(markup, /<input[^>]+type="week"[^>]+value="2026-W53"/);
  assert.match(markup, /NVLink snapshot · 2026-W51/);
  assert.match(markup, /<strong>2026-W51<[/]strong><span>No samples<[/]span>/);
  assert.match(markup, /Thermal violin and box plots by facility in degrees Celsius/);
  assert.match(markup, /<td>w53<[/]td><td>FXHC<[/]td><td>GPU Offset Max<[/]td><td>120<[/]td>/);
});
