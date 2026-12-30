import { api } from '../../common/lib/api.js';

export async function loadSession() {
  const session = await api('/api/session');
  if (session.authenticated || !session.developmentMode || new URLSearchParams(window.location.search).has('auth')) {
    return session;
  }
  const response = await fetch('/auth/development/restore', { method: 'POST', mode: 'same-origin' });
  if (!response.ok) return session;
  const result = await response.json();
  return result.restored ? api('/api/session') : session;
}
