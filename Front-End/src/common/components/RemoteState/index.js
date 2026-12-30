import { Notice } from '../Notice/index.js';

export function RemoteState({ result, children }) {
  if (result.isPending) return <Notice>Loading…</Notice>;
  if (result.isError) return <Notice error>{result.error?.message}</Notice>;
  return <>{children}</>;
}
