import { api } from './api';

// Every caller sharing a page must agree on its size, including the command palette.
// Keep the resource name first so existing mutation invalidations cover all pages.
const limit = 200;
export const lookupQueries = {
  flows: { queryKey: ['flows', limit], queryFn: () => api.listFlows(limit) },
  deployments: { queryKey: ['deployments', limit], queryFn: () => api.listDeployments(limit) },
  blocks: { queryKey: ['blocks', limit], queryFn: () => api.listBlocks(limit) },
} as const;
