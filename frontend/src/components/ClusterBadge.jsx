import { fetchCluster } from '../services/clusterApi.js';
import useApi from '../services/useApi.js';
import './ClusterBadge.css';

function formatComputedAt(value) {
  if (!value) return null;

  const date = new Date(value);

  if (Number.isNaN(date.getTime())) return null;

  return new Intl.DateTimeFormat('en-GB', {
    dateStyle: 'medium',
    timeStyle: 'short',
    timeZone: 'UTC',
  }).format(date) + ' UTC';
}

export default function ClusterBadge({ profileId }) {
  const { data, loading, error } = useApi(
    (signal) => fetchCluster(profileId, { signal }),
    [profileId]
  );

  if (loading) {
    return (
      <span
        className="cluster-status cluster-status--loading"
        role="status"
      >
        Loading business cluster...
      </span>
    );
  }

  if (error || !data) {
    return (
      <span
        className="cluster-status cluster-status--error"
        role="alert"
      >
        Unable to load business cluster.
      </span>
    );
  }

  if (!data.computed) {
    return (
      <span
        className="cluster-status"
        role="status"
      >
        Business clustering has not been computed yet.
      </span>
    );
  }

  if (!data.assigned) {
    return (
      <span
        className={`cluster-status ${
          data.stale ? 'cluster-status--stale' : ''
        }`}
        role="status"
      >
        {data.stale
          ? 'No stored cluster assignment. Results may be out of date.'
          : 'No business cluster assigned.'}
      </span>
    );
  }

  const computedAt = formatComputedAt(data.computed_at);

  const tooltip = [
    `Cluster ID: ${data.cluster_id}`,
    `${data.cluster_size} profiles in this cluster`,
    computedAt ? `Computed: ${computedAt}` : null,
    `Computed revision: ${data.computed_revision ?? 'Unknown'}`,
    `Current revision: ${data.data_revision ?? 'Unknown'}`,
    data.stale ? 'Results may be out of date' : 'Up to date',
  ]
    .filter(Boolean)
    .join('\n');

  return (
    <span
      className="business-cluster"
      role="group"
      aria-label="Business cluster"
      title={tooltip}
    >
      <span className="business-cluster__prefix">
        Business cluster:
      </span>

      <span className="badge cluster business-cluster__label">
        {data.cluster_label}
      </span>

      <span className="business-cluster__size">
        {data.cluster_size}{' '}
        {data.cluster_size === 1 ? 'profile' : 'profiles'}
      </span>

      {data.stale ? (
        <span
          className="business-cluster__freshness business-cluster__freshness--stale"
          role="status"
        >
          Out of date
        </span>
      ) : (
        <span className="business-cluster__freshness">
          Up to date
        </span>
      )}
    </span>
  );
}