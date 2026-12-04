import { apiGet } from './profilesApi.js';

export async function fetchPartners(profileId, options = {}) {
  const data = await apiGet(
    `/profiles/${encodeURIComponent(profileId)}/partners`,
    options
  );

  if (!data || !Array.isArray(data.partners)) {
    throw new Error('Invalid partners API response');
  }

  return data;
}