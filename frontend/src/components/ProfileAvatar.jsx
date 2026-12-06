export default function ProfileAvatar({ name }) {
  const initials = name.trim().split(/\s+/).slice(0, 2)
    .map((word) => Array.from(word)[0] ?? '')
    .join('')
    .toLocaleUpperCase();

  return <span className="profile-avatar" aria-hidden="true">{initials || '—'}</span>;
}
