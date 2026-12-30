import { Link } from 'react-router-dom';
import styles from './style.module.css';

export function WorkspaceHeader({ session }) {
  return <header className={styles.topbar}>
    <Link to="/" className={styles.brand}>Industrial Analytics</Link>
    {session?.developmentMode && <span className={styles.badge}>
      {session.developmentSkipLogin ? 'Local development · Test access' : 'Local development'}
    </span>}
    {session?.authenticated && <div className={styles.account}>
      <span>{session.displayName}</span>
      <form action="/auth/logout" method="post"><button type="submit">Sign out</button></form>
    </div>}
  </header>;
}
