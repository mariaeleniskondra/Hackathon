
import { Link as RouterLink } from 'react-router-dom';

export default function PartnerCard({ partner }) {
  const score = Math.round(partner.match_score * 100);

  const metadata = [
    partner.category,
    partner.location,
  ].filter(Boolean).join(' · ');

  const matchedSkills = Array.isArray(partner.matched_skills)
    ? partner.matched_skills
    : [];

  return (
    <li className="partner-card">
      <div className="partner-card-header">
        <div className="partner-card-identity">
          <span className="partner-rank">
            Rank #{partner.rank_position}
          </span>

          <h4>
            <RouterLink to={`/profiles/${partner.id}`}>
              {partner.name}
            </RouterLink>
          </h4>

          {metadata && (
            <p className="muted small">{metadata}</p>
          )}
        </div>

        <div className="partner-score-block">
          <span className="partner-score-value">
            {score}%
          </span>
          <span className="muted small">Match score</span>
        </div>
      </div>

      <progress
        className="partner-score-bar"
        value={score}
        max={100}
        aria-label={`Match score: ${score}%`}
      />

      {matchedSkills.length > 0 && (
        <div className="partner-skills">
          <h5>Matched skills</h5>

          <ul className="chips">
            {matchedSkills.map((skill) => (
              <li key={skill}>{skill}</li>
            ))}
          </ul>
        </div>
      )}

      {partner.match_reason && (
        <div className="partner-reason">
          <h5>Why this partner?</h5>
          <p>{partner.match_reason}</p>
        </div>
      )}
    </li>
  );
}
