import { Link as RouterLink } from 'react-router-dom';
import { apiGet } from '../services/profilesApi.js';
import useApi from '../services/useApi.js';

// TEMPORARY - owner after merge: Niki
export default function PotentialPartners({ profileId }) {
  const { data, loading, error } = useApi(
    (signal) => apiGet(`/profiles/${profileId}/partners`, { signal }),
    [profileId]
  );

  return (
    <div className="panel">
      <h3>Potential partners</h3>
      {loading && <p className="muted">Loading…</p>}
      {error && <p className="muted">Partner suggestions are not available yet.</p>}
      {data?.stale && <p className="warning">Results may be out of date.</p>}
      {data && data.results.length === 0 && <p className="muted">No partner suggestions.</p>}
      {data && data.results.length > 0 && (
        <ul className="ml-list">
          {data.results.map((r) => (
            <li key={r.id}>
              <div>
                <RouterLink to={`/profiles/${r.id}`}>{r.name}</RouterLink>
                {r.match_reason && <p className="muted small">{r.match_reason}</p>}
              </div>
              <span className="score">{Math.round(r.match_score * 100)}%</span>
            </li>
          ))}
        </ul>
      )}
    </div>
  );
}
