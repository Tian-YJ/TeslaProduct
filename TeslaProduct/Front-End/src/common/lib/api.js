import { QueryClient } from '@tanstack/react-query';

export const queryClient = new QueryClient({ defaultOptions: { queries: { retry: false, staleTime: 30000 } } });

export async function api(path) {
  const response = await fetch(path, { headers: { Accept: 'application/json' } });
  if (!response.ok) {
    if (path !== '/api/session' && (response.status === 401 || response.status === 403)) {
      void queryClient.invalidateQueries({ queryKey: ['session'] });
    }
    const result = await response.json().catch(() => ({}));
    throw new Error(result.error || 'The request failed.');
  }
  return response.json();
}
