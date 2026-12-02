const BASE_URL = (import.meta.env.VITE_API_URL || '').replace(/\/$/, '');
const USE_SAMPLE = import.meta.env.VITE_USE_SAMPLE === 'true';

export class ApiError extends Error {
  constructor(status, message) {
    super(message);
    this.status = status;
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

async function loadSample() {
  const mod = await import('../../../datasets/sample_profiles.json');
  return mod.default;
}

function paginate(items, page, limit) {
  const total = items.length;
  const start = (page - 1) * limit;
  return { results: items.slice(start, start + limit), page, limit, total, totalPages: Math.ceil(total / limit) };
}

export async function fetchProfiles(params = {}, options = {}) {
  const page = Number(params.page) || 1;
  const limit = Number(params.limit) || 20;

  if (USE_SAMPLE) {
    const all = await loadSample();
    const q = (params.search || '').toLowerCase();
    const filtered = all.filter((p) => {
      if (params.type && p.type !== params.type) return false;
      if (!q) return true;
      return [p.name, p.description, ...p.skills, ...p.services, ...p.products].join(' ').toLowerCase().includes(q);
    });
    return paginate(filtered, page, limit);
  }

  const query = new URLSearchParams();
  Object.entries({ ...params, page, limit }).forEach(([key, value]) => {
    if (value !== undefined && value !== null && value !== '') query.set(key, value);
  });
  return apiGet(`/profiles?${query}`, options);
}

export async function fetchProfile(id, options = {}) {
  if (USE_SAMPLE) {
    const all = await loadSample();
    const profile = all.find((p) => String(p.id) === String(id));
    if (!profile) throw new ApiError(404, 'Profile not found');
    return profile;
  }
  return apiGet(`/profiles/${encodeURIComponent(id)}`, options);
}
