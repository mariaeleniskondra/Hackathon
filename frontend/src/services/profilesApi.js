// All calls from React to the Express API go through this file.
// VITE_API_URL empty -> relative /api, which the Vite proxy forwards to http://localhost:5000.
const BASE_URL = (import.meta.env.VITE_API_URL || '').replace(/\/$/, '');

export class ApiError extends Error {
  constructor(status, message, body = null) {
    super(message);
    this.status = status;
    this.body = body; // full response body, e.g. the result of a failed sync
  }
}

export async function apiGet(path, { signal } = {}) {
  const res = await fetch(`${BASE_URL}/api${path}`, { signal });
  const body = await res.json().catch(() => ({}));
  if (!res.ok) {
    throw new ApiError(res.status, body.error || `Request failed (${res.status})`);
  }
  return body;
}

export async function apiPost(path, data, { signal } = {}) {
  const res = await fetch(`${BASE_URL}/api${path}`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(data),
    signal,
  });
  const body = await res.json().catch(() => ({}));
  if (!res.ok) {
    throw new ApiError(res.status, body.error || `Request failed (${res.status})`, body);
  }
  return body;
}

// params: { search, type, category, location, skill, source, page, limit }
// Empty values are left out of the URL.
export function fetchProfiles(params = {}, options = {}) {
  const query = new URLSearchParams();
  Object.entries(params).forEach(([key, value]) => {
    if (value !== undefined && value !== null && value !== '') query.set(key, value);
  });
  return apiGet(`/profiles?${query}`, options);
}

export function fetchProfile(id, options = {}) {
  return apiGet(`/profiles/${encodeURIComponent(id)}`, options);
}

// { types, categories, locations, sources, skills }, each a list of { value, count }
export function fetchFilters(options = {}) {
  return apiGet('/filters', options);
}
