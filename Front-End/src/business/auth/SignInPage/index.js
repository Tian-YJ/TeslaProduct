import { useSearchParams } from 'react-router-dom';
import { SignInLayout } from '../SignInLayout/index.js';
import { Status } from '../../../common/components/Status/index.js';
import styles from './style.module.css';

export function SignInPage({ session }) {
  const [params] = useSearchParams();
  const messages = {
    unavailable: 'Enterprise sign-in is currently unavailable.',
    failed: 'We couldn’t sign you in. Please try again.',
    expired: 'Your sign-in request expired. Please sign in again.',
    'dev-invalid': 'The development access code is incorrect.',
  };
  const authState = params.get('auth') ?? '';
  const message = Object.hasOwn(messages, authState) ? messages[authState] : undefined;
  const development = session.developmentMode;
  const profiles = Object.entries(session.developmentProfiles || {});
  const defaultProfiles = [['analyst', 'Product analyst'], ['applicant', 'Access applicant']];
  return <SignInLayout development={development}>
    {!development && <p className={styles.signInIntro}>Sign in with your NVIDIA corporate account.</p>}
    {message && <Status error>{message}</Status>}
    {development ? <form action="/auth/development" method="post" className={styles.devForm}>
      <label htmlFor="dev-code">Development access code</label>
      <input id="dev-code" name="code" type="password" autoComplete="off" required maxLength={36}
        aria-invalid={authState === 'dev-invalid' || undefined}/>
      {session.developmentLocalEntry !== false && <>
        <fieldset className={styles.profiles}><legend>Development profile</legend>
          {(profiles.length ? profiles : defaultProfiles).map(([profile, label]) =>
            <label key={profile}><input type="radio" name="profile" value={profile} defaultChecked={profile === 'analyst'}/>{label}</label>
          )}
        </fieldset>
        <label className={styles.rememberBrowser}>
          <input type="checkbox" name="remember" value="yes" defaultChecked/>Remember this browser
        </label>
      </>}
      <button className={styles.primary} type="submit">Sign in to the test portal</button>
    </form> : session.ssoConfigured
      ? <a className={styles.primary} href="/auth/login">
          Continue with enterprise SSO <span aria-hidden="true">→</span>
        </a>
      : <>
          <button className={styles.primary} disabled>Continue with enterprise SSO</button>
          {authState !== 'unavailable' && <Status>Enterprise sign-in is currently unavailable.</Status>}
        </>}
    {session.developmentSkipLogin && <p className={styles.signInHelp}><a href="/">Continue as test analyst</a></p>}
    {!development && <p className={styles.signInHelp}>For sign-in support, contact your enterprise identity administrator.</p>}
  </SignInLayout>;
}
