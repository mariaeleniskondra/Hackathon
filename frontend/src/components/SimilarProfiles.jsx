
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
    <section className="panel similarity-panel" aria-label="Similar profiles">

      <h2>Similar profiles</h2>

      {loading && (
        <p className="state muted" role="status">
          Loading similar profiles...
        </p>
      )}

      {!loading && error && (
        <p className="state error" role="alert">
          Similar profiles are currently unavailable.
        </p>
      )}

      {!loading && !error && data && (
        <>
          {data.computed === false ? (
            <p className="state muted" role="status">
              Similarity has not been computed yet.
            </p>
          ) : (
            <>
              {data.stale && (
                <p className="state warning" role="status">
                  Results may be out of date.
                  A new similarity calculation is required.
                </p>
              )}

              {results.length === 0 && (
                <p className="state muted" role="status">
                  No similar profiles found.
                </p>
              )}

              {results.length > 0 && (
                <>
                  <p className="muted recommendation-intro">
                    Top {results.length} similar profiles
                    based on TF-IDF and cosine similarity.
                  </p>

                  <ul className="ml-list">
                    {results.map((r) => {
                      const score = r.similarity_score * 100;
                      const percentage = score.toFixed(1);

                      return (
                        <li key={r.id}>
                          <div className="similarity-header">
                            <RouterLink to={`/profiles/${r.id}`}>
                              {r.rank_position}. {r.name}
                            </RouterLink>
                            <span className="score">{percentage}%</span>
                          </div>
                          <p className="muted small">
                            {[r.category, r.location].filter(Boolean).join(' · ')}
                          </p>
                          <meter
                            className="score-bar"
                            min={0}
                            max={100}
                            value={Math.min(100, Math.max(0, score))}
                            aria-label={`Similarity to ${r.name}`}
                          />
                        </li>
                      );
                    })}
                  </ul>
                </>
              )}

            </>
          )}
        </>
      )}

    </section>
  );
}
