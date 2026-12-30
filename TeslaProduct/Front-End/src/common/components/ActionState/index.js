import { Notice } from '../Notice/index.js';

export function ActionState({ action }) {
  return action.isError ? <Notice error>{action.error?.message}</Notice> : action.isSuccess ? <Notice>Changes saved.</Notice> : null;
}
