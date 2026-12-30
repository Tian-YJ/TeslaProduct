import { Notice } from '../Notice/index.js';
import ui from './style.module.css';

export function DataTable({ headers, rows, empty = 'No matching records.', keepHeaders = false }) {
  if (!rows.length && !keepHeaders) return <Notice>{empty}</Notice>;
  return <div className={ui.scroll}><table>
    <thead><tr>{headers.map((header, i) => <th key={i} scope="col">{header}</th>)}</tr></thead>
    <tbody>{rows.length
      ? rows.map((row, i) => <tr key={i}>{row.map((cell, j) => <td key={j}>{cell}</td>)}</tr>)
      : <tr><td colSpan={headers.length}><Notice>{empty}</Notice></td></tr>}</tbody>
  </table></div>;
}
