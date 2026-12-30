import { useQuery } from '@tanstack/react-query';
import { loadSession } from '../business/auth/session.js';
import { SignInLayout } from '../business/auth/SignInLayout/index.js';
import { SignInPage } from '../business/auth/SignInPage/index.js';
import { WorkspaceShell } from '../business/workspace/WorkspaceShell/index.js';
import { Status } from '../common/components/Status/index.js';
import styles from './style.module.css';
import { PortalRoutes } from '../router/index.js';

export function App() {
  const result = useQuery({ queryKey: ['session'], queryFn: loadSession, staleTime: 0, refetchInterval: 30000 });
  if (result.isPending) return <SignInLayout><Status>Checking your session…</Status></SignInLayout>;
  if (result.isError) return <SignInLayout>
    <Status error>{result.error.message}</Status>
    <button className={styles.primary} type="button" disabled={result.isFetching} onClick={() => void result.refetch()}>
      Try again
    </button>
  </SignInLayout>;
  const session = result.data;
  if (!session.authenticated) return <SignInPage session={session}/>;
  return <WorkspaceShell session={session}><PortalRoutes session={session}/></WorkspaceShell>;
}
