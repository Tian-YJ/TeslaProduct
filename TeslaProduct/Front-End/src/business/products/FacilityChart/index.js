import { BarChart } from 'echarts/charts';
import { AriaComponent, GridComponent, TooltipComponent } from 'echarts/components';
import { init, use } from 'echarts/core';
import { CanvasRenderer } from 'echarts/renderers';
import { useEffect, useRef } from 'react';
import styles from './style.module.css';

use([BarChart, AriaComponent, GridComponent, TooltipComponent, CanvasRenderer]);

export function FacilityChart({ rows }) {
  const element = useRef(null);
  useEffect(() => {
    if (!element.current) return;
    const chart = init(element.current);
    chart.setOption({
      aria: { enabled: true },
      tooltip: { trigger: 'axis', valueFormatter: (value) => value == null ? 'No matched data' : String(value) },
      grid: { left: 65, right: 24, top: 12, bottom: 30 },
      xAxis: { type: 'category', data: rows.map(row => row.facility) },
      yAxis: { type: 'value', name: 'Devices', minInterval: 1 },
      series: [{ type: 'bar', name: 'Tested devices', itemStyle: { color: '#426600' }, data: rows.map(row => row.devices) }],
    });
    const observer = new ResizeObserver(() => chart.resize());
    observer.observe(element.current);
    return () => { observer.disconnect(); chart.dispose(); };
  }, [rows]);
  return <div ref={element} className={styles.chart} aria-label="Tested devices by facility"/>;
}
