import styles from './style.module.css';

export function Status({ children, error = false }) {
  return <p role={error ? 'alert' : 'status'} className={error ? styles.error : styles.note}>{children}</p>;
}
