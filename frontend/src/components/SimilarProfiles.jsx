import { Link as RouterLink } from 'react-router-dom';
import { apiGet } from '../services/profilesApi.js';
import useApi from '../services/useApi.js';

// TEMPORARY - owner after merge: Milena
export default function SimilarProfiles({ profileId }) {
  const { data, loading, error } = useApi(
    (signal) => apiGet(`/profiles/${profileId}/similar`, { signal }),
    [profileId]
  );

  return (
    <div className="panel">
      <h3>Similar profiles</h3>
      {loading && <p className="muted">Loading…</p>}
      {error && <p className="muted">Similar profiles are not available yet.</p>}
      {data?.stale && <p className="warning">Results may be out of date.</p>}
      {data && data.results.length === 0 && <p className="muted">No similar profiles found.</p>}
      {data && data.results.length > 0 && (
        <ul className="ml-list">
          {data.results.map((r) => (
            <li key={r.id}>
              <RouterLink to={`/profiles/${r.id}`}>{r.name}</RouterLink>
              <span className="score">{Math.round(r.similarity_score * 100)}%</span>
            </li>
          ))}
        </ul>
      )}
    </div>
  );
}
