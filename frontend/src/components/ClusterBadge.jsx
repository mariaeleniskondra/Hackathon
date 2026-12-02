import { apiGet } from '../services/profilesApi.js';
import useApi from '../services/useApi.js';

// TEMPORARY - owner after merge: Niki
export default function ClusterBadge({ profileId }) {
  const { data } = useApi(
    (signal) => apiGet(`/profiles/${profileId}/cluster`, { signal }),
    [profileId]
  );

  if (!data || data.cluster_id === null || data.cluster_id === undefined) return null;

  return (
    <span className="badge cluster" title={`${data.cluster_size} profiles in this cluster`}>
      {data.cluster_label || `Cluster ${data.cluster_id}`}
    </span>
  );
}
