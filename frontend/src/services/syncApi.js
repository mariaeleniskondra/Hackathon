import { apiGet, apiPost } from './profilesApi.js';

// { results: [{ id, key, name, source_url, syncable, profile_count, last_sync }] }
// last_sync: null or { id, mode, status, started_at, finished_at }
export function fetchSources(options = {}) {
  return apiGet('/sources', options);
}

// params: { source, page, limit }. Empty values are left out of the URL.
// { results, page, limit, total, totalPages }
export function fetchSyncLogs(params = {}, options = {}) {
  const query = new URLSearchParams();
  Object.entries(params).forEach(([key, value]) => {
    if (value !== undefined && value !== null && value !== '') query.set(key, value);
  });
  return apiGet(`/sync/logs?${query}`, options);
}

// mode: 'full' | 'incremental'
// 200 -> { status: 'success' | 'partial', inserted, updated, skipped, failed, error_summary?, ml_run? }
// 500 -> ApiError whose body has status 'failed' (with the counters and error_summary)
// 409 -> ApiError: another sync is already running
export function runSync(sourceKey, mode) {
  return apiPost(`/sync/${encodeURIComponent(sourceKey)}`, { mode });
}
