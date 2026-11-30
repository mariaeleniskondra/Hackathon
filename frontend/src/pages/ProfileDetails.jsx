import { Link as RouterLink, useParams } from 'react-router-dom';
import { fetchProfile } from '../services/profilesApi.js';
import useApi from '../services/useApi.js';
import ClusterBadge from '../components/ClusterBadge.jsx';
import SimilarProfiles from '../components/SimilarProfiles.jsx';
import PotentialPartners from '../components/PotentialPartners.jsx';

function TermList({ title, items }) {
  return (
    <div className="terms">
      <h4>{title}</h4>
      {items && items.length > 0 ? (
        <ul className="chips">
          {items.map((t) => (
            <li key={t}>{t}</li>
          ))}
        </ul>
      ) : (
        <p className="muted">None listed</p>
      )}
    </div>
  );
}

function safeUrl(url) {
  try {
    const u = new URL(url);
    return u.protocol === 'http:' || u.protocol === 'https:' ? u.href : null;
  } catch {
    return null;
  }
}

export default function ProfileDetails() {
  const { id } = useParams();
  const { data: profile, loading, error } = useApi((signal) => fetchProfile(id, { signal }), [id]);

  if (loading) return <p className="muted">Loading profile…</p>;
  if (error) {
    return (
      <section>
        <p className="error">
          {error.status === 404 ? 'This profile does not exist.' : `Could not load profile: ${error.message}`}
        </p>
        <RouterLink to="/">Back to search</RouterLink>
      </section>
    );
  }

  const originalUrl = safeUrl(profile.profile_url);

  return (
    <section className="details">
      <RouterLink to="/">← Back to search</RouterLink>
      <div className="details-header">
        <h1>{profile.name}</h1>
        <span className="badge">{profile.type}</span>
        <ClusterBadge profileId={profile.id} />
      </div>
      <p className="muted">{[profile.category, profile.location].filter(Boolean).join(' · ')}</p>
      <p>{profile.description || <em>No description</em>}</p>

      <div className="terms-grid">
        <TermList title="Skills" items={profile.skills} />
        <TermList title="Services" items={profile.services} />
        <TermList title="Products" items={profile.products} />
        <TermList title="Needs" items={profile.needs} />
      </div>

      <p className="muted">
        Source: <strong>{profile.source}</strong>
        {originalUrl && (
          <>
            {' · '}
            <a href={originalUrl} target="_blank" rel="noopener noreferrer">
              View on original platform
            </a>
          </>
        )}
      </p>

      <div className="ml-grid">
        <SimilarProfiles profileId={profile.id} />
        <PotentialPartners profileId={profile.id} />
      </div>
    </section>
  );
}
