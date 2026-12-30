import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query';

export const WORKSPACE_API = '/api/workspace';
export const MANAGEMENT_API = WORKSPACE_API + '/manage';

async function workspaceApi(path, method = 'GET', payload) {
  const response = await fetch(path, { method, headers: { Accept: 'application/json', ...(payload === undefined ? {} : { 'Content-Type': 'application/json' }) },
    ...(payload === undefined ? {} : { body: JSON.stringify(payload) }) });
  const result = await response.json().catch(() => ({}));
  if (!response.ok) throw new Error(result.error || 'The request could not be completed.');
  return result;
}

export function useResource(path, enabled = true, scope) {
  const queryKey = scope === undefined ? ['workspace', path] : ['workspace', path, scope];
  return useQuery({ queryKey, queryFn: () => workspaceApi(path), enabled, staleTime: 0 });
}

export function useWorkspaceAction() {
  const client = useQueryClient();
  return useMutation({
    mutationFn: ({ path, method = 'POST', body = {} }) =>
      workspaceApi(path, method, body),
    onSuccess: async () => {
      await Promise.all([client.invalidateQueries({ queryKey: ['workspace'] }), client.invalidateQueries({ queryKey: ['session'] })]);
    },
  });
}
