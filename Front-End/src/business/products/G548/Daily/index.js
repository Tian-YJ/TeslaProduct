import { G548TestReport } from '../TestReport/index.js';

export function G548Daily({ session }) {
  return <G548TestReport session={session} period="daily"/>;
}
