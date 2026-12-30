import ui from './style.module.css';

export function PageTitle({ title, summary, action }) {
  return <div className={ui.heading}><div><h1>{title}</h1><p>{summary}</p></div>{action}</div>;
}
