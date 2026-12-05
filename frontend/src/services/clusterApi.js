import { apiGet } from './profilesApi.js';

export async function fetchCluster(profileId, options = {}) {
  const data = await apiGet(
    `/profiles/${encodeURIComponent(profileId)}/cluster`,
    options
  );

  if (
    !data ||
    typeof data.computed !== 'boolean' ||
    typeof data.assigned !== 'boolean' ||
    typeof data.stale !== 'boolean'
  ) {
    throw new Error('Invalid cluster API response');
  }

  if (data.assigned) {
    if (
      !data.computed ||
      !Number.isInteger(data.cluster_id) ||
      data.cluster_id < 0 ||
      typeof data.cluster_label !== 'string' ||
      !data.cluster_label.trim() ||
      !Number.isInteger(data.cluster_size) ||
      data.cluster_size < 1
    ) {
      throw new Error('Invalid cluster assignment');
    }
  }

  return data;
}