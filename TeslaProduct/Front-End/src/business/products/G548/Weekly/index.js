import { G548TestReport } from '../TestReport/index.js';

export function G548Weekly({ session }) {
  return <div data-report-layout="wide">
    <G548TestReport session={session} period="weekly"/>
  </div>;
}
