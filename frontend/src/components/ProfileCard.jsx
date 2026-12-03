import { Link as RouterLink } from 'react-router-dom';

export default function ProfileCard({ profile }) {
  return (
    <article className="card">
      <div className="card-header">
        <h3>{profile.name}</h3>
        <span className={`badge type-${profile.type.replace(/\s+/g, '-').toLowerCase()}`}>
          {profile.type}
        </span>
      </div>
      <p className="muted">{[profile.category, profile.location].filter(Boolean).join(' · ')}</p>
      <p className="description">{profile.description || <em>No description</em>}</p>
      <div className="card-footer">
        <span className="badge source">{profile.source}</span>
        <RouterLink className="button" to={`/profiles/${profile.id}`}>View details</RouterLink>
      </div>
    </article>
  );
}
