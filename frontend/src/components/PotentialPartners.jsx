
import { fetchPartners } from '../services/partnersApi.js';
import useApi from '../services/useApi.js';
import PartnerCard from './PartnerCard.jsx';
import './PotentialPartners.css';

function formatComputedAt(value) {
  if (!value) return null;

  const date = new Date(value);

  if (Number.isNaN(date.getTime())) {
    return null;
  }

  return date.toLocaleString('en-GB', {
    dateStyle: 'medium',
    timeStyle: 'short',
    timeZone: 'UTC',
  }) + ' UTC';
}

export default function PotentialPartners({ profileId }) {
  const { data, loading, error } = useApi(
    (signal) => fetchPartners(profileId, { signal }),
    [profileId]
  );

  const partners = data?.partners ?? [];

  const notComputed = Boolean(data) && (
    data.computed_revision == null ||
    data.computed_at == null
  );

  const computedAt = formatComputedAt(data?.computed_at);

  return (
    <section
      className="panel partners-panel"
      aria-label="Potential partners"
      aria-busy={loading}
    >
      <div className="partners-panel-header">
        <h2>Potential partners</h2>

        {!loading && !error && partners.length > 0 && (
          <span className="partners-count">
            {partners.length} suggestions
          </span>
        )}
      </div>

      <p className="muted recommendation-intro">
        Suggested collaborators based on complementary
        skills, services and business needs.
      </p>

      {loading && (
        <p className="state muted" role="status">
          Loading partner suggestions...
        </p>
      )}

      {!loading && error && (
        <p className="state error" role="alert">
          Unable to load partner suggestions.
          Please try again later.
        </p>
      )}

      {!loading && !error && data && (
        <>
          {notComputed && (
            <p className="state muted" role="status">
              Partner suggestions have not been
              computed yet.
            </p>
          )}

          {!notComputed && data.stale && (
            <p className="state warning" role="status">
              These suggestions may be out of date.
              Updated recommendations require a new
              matchmaking computation.
            </p>
          )}

          {!notComputed && partners.length === 0 && (
            <p className="state muted" role="status">
              {data.stale
                ? 'No stored partner suggestions are available.'
                : 'No matching partners found.'}
            </p>
          )}

          {partners.length > 0 && (
            <>
              <ul className="partner-list">
                {partners.map((partner) => (
                  <PartnerCard
                    key={partner.id}
                    partner={partner}
                  />
                ))}
              </ul>

              <p className="muted partners-score-note">
                Match scores indicate rule-based compatibility,
                not the probability of a successful collaboration.
              </p>
            </>
          )}

          {!notComputed && (
            <footer className="partners-footer">
              {computedAt && (
                <p>Last computed: {computedAt}</p>
              )}

              {data.computed_revision != null && (
                <p>
                  Computed revision: {data.computed_revision}
                  {data.data_revision != null && (
                    <> · Current revision: {data.data_revision}</>
                  )}
                </p>
              )}
            </footer>
          )}
        </>
      )}
    </section>
  );
}
