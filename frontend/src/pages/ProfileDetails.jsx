import { Link as RouterLink, useParams } from 'react-router-dom';
import { fetchProfile } from '../services/profilesApi.js';
import useApi from '../services/useApi.js';
import ProfileAvatar from '../components/ProfileAvatar.jsx';
import ClusterBadge from '../components/ClusterBadge.jsx';
import SimilarProfiles from '../components/SimilarProfiles.jsx';
import PotentialPartners from '../components/PotentialPartners.jsx';

function TermList({ title, items }) {
  return (
    <div className="panel terms">
      <h2>{title}</h2>
      {items && items.length > 0 ? (
        <ul className="chips">
          {items.map((t) => (
            <li key={t}>{t}</li>
          ))}
        </ul>
      ) : (
        <p className="muted small">None listed</p>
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

  if (loading) return <p className="state muted" role="status">Loading profile…</p>;
  if (error) {
    return (
      <section>
        <p className="state error" role="alert">
          {error.status === 404 ? 'This profile does not exist.' : `Could not load profile: ${error.message}`}
        </p>
        <RouterLink className="back-link" to="/">Back to profiles</RouterLink>
      </section>
    );
  }

  const originalUrl = safeUrl(profile.profile_url);

  return (
    <section className="details">
      <RouterLink className="back-link" to="/">← Back to profiles</RouterLink>
      <div className="panel profile-overview">
        <header className="profile-identity details-header">
          <ProfileAvatar name={profile.name} />
          <div className="details-identity">
            <h1>{profile.name}</h1>
            {(profile.category || profile.location) && (
              <p className="details-metadata muted small">{[profile.category, profile.location].filter(Boolean).join(' · ')}</p>
            )}
          </div>
          <div className="profile-badges">
            <span className="badge">{profile.type}</span>
            <span className="badge source">{profile.source}</span>
          </div>
        </header>
        <p className="details-description">{profile.description || <em>No description</em>}</p>
        {originalUrl && (
          <a className="profile-link" href={originalUrl} target="_blank" rel="noopener noreferrer">
            View original profile <span aria-hidden="true">↗</span>
          </a>
        )}
      </div>

      <div className="terms-grid">
        <TermList title="Skills" items={profile.skills} />
        <TermList title="Services" items={profile.services} />
        <TermList title="Products" items={profile.products} />
        <TermList title="Needs" items={profile.needs} />
      </div>

      <section className="panel cluster-panel" aria-labelledby="cluster-heading">
        <h2 id="cluster-heading">Business cluster</h2>
        <ClusterBadge profileId={profile.id} />
      </section>

      <div className="ml-grid">
        <SimilarProfiles profileId={profile.id} />
        <PotentialPartners profileId={profile.id} />
      </div>
    </section>
  );
}
