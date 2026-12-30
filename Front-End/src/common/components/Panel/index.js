import ui from './style.module.css';

export function Panel({ title, children }) {
  return <section className={ui.panel}><h2>{title}</h2>{children}</section>;
}
