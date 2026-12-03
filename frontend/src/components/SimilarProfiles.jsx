
import { Link as RouterLink } from 'react-router-dom';
import { apiGet } from '../services/profilesApi.js';
import useApi from '../services/useApi.js';

export default function SimilarProfiles({ profileId }) {

  const { data, loading, error } = useApi(
    (signal) => apiGet(
      `/profiles/${encodeURIComponent(profileId)}/similar`,
      { signal }
    ),
    [profileId]
  );

  const results = Array.isArray(data?.results)
    ? data.results
    : [];

  return (
    <div className="panel">

      <h3>Similar profiles</h3>

      {loading && (
        <p className="muted">
          Loading similar profiles...
        </p>
      )}

      {!loading && error && (
        <p className="warning">
          Similar profiles are currently unavailable.
        </p>
      )}

      {!loading && !error && data && (
        <>
          {data.computed === false ? (
            <p className="muted">
              Similarity has not been computed yet.
            </p>
          ) : (
            <>
              {data.stale && (
                <p className="warning">
                  Results may be out of date.
                  A new similarity calculation is required.
                </p>
              )}

              {results.length === 0 && (
                <p className="muted">
                  No similar profiles found.
                </p>
              )}

              {results.length > 0 && (
                <>
                  <p className="muted">
                    Top {results.length} similar profiles
                    based on TF-IDF and cosine similarity.
                  </p>

                  <ul className="ml-list">

                    {results.map((r) => (

                      <li key={r.id}>

                        <div style={{ flex: 1, minWidth: 0 }}>

                          <RouterLink to={`/profiles/${r.id}`}>
                            {r.rank_position}. {r.name}
                          </RouterLink>

                          <div className="muted">
                            {[r.category, r.location]
                              .filter(Boolean)
                              .join(' · ')}
                          </div>

                          <div
                            style={{
                              height: '6px',
                              backgroundColor: '#e5e7eb',
                              borderRadius: '4px',
                              marginTop: '8px',
                              overflow: 'hidden'
                            }}
                          >
                            <div
                              style={{
                                width: `${Math.min(
                                  100,
                                  Math.max(
                                    0,
                                    r.similarity_score * 100
                                  )
                                )}%`,
                                height: '100%',
                                backgroundColor: '#3b82f6',
                                borderRadius: '4px'
                              }}
                            />
                          </div>

                        </div>

                        <span className="score">
                          {(r.similarity_score * 100).toFixed(1)}%
                        </span>

                      </li>

                    ))}

                  </ul>
                </>
              )}

            </>
          )}
        </>
      )}

    </div>
  );
}
