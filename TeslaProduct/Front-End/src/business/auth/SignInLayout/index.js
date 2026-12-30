import { Link } from 'react-router-dom';
import styles from './style.module.css';

export function SignInLayout({ children, development = false }) {
  return <div className={styles.signInPage}>
    <header className={styles.signInHeader}>
      <Link to="/">TeslaProduct</Link>
      {development && <span className={styles.badge}>Development</span>}
    </header>
    <main className={styles.welcome}>
      <section className={styles.signIn} aria-labelledby="sign-in-title">
        <h1 id="sign-in-title">Industrial Analytics</h1>
        {children}
      </section>
    </main>
  </div>;
}
