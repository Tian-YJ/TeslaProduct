import ui from './style.module.css';

export function Notice({ children, error = false }) {
  return <p className={error ? ui.error : ui.notice} role={error ? 'alert' : 'status'}>{children}</p>;
}
