import { Link as RouterLink } from 'react-router-dom';
import ProfileAvatar from './ProfileAvatar.jsx';

export default function ProfileCard({ profile }) {
  const metadata = [profile.category, profile.location].filter(Boolean).join(' · ');

  return (
    <article className="card profile-card">
      <header className="profile-identity">
        <ProfileAvatar name={profile.name} />
        <div>
          <h3>{profile.name}</h3>
          {metadata && <p className="metadata muted small">{metadata}</p>}
        </div>
      </header>
      <p className="description">{profile.description || <em>No description</em>}</p>
      <footer className="card-footer">
        <div className="profile-badges">
          <span className={`badge type-${profile.type.replace(/\s+/g, '-').toLowerCase()}`}>{profile.type}</span>
          <span className="badge source">{profile.source}</span>
        </div>
        <RouterLink
          className="profile-link"
          aria-label={`View profile for ${profile.name}`}
          to={`/profiles/${profile.id}`}
        >
          View Profile <span aria-hidden="true">›</span>
        </RouterLink>
      </footer>
    </article>
  );
}
