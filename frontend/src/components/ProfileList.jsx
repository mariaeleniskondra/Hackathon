import ProfileCard from './ProfileCard.jsx';

// Shows the result list with its own loading / error / empty states.
// data is the API answer: { results, page, limit, total, totalPages }
export default function ProfileList({ data, loading, error, search }) {
  if (loading) return <p className="muted">Loading profiles…</p>;
  if (error) return <p className="error">Could not load profiles: {error.message}</p>;
  if (!data) return null;
  if (data.results.length === 0) {
    return <p className="muted">No profiles match your search. Try fewer filters or another word.</p>;
  }

  const first = (data.page - 1) * data.limit + 1;
  const last = first + data.results.length - 1;

  return (
    <>
      <p className="muted">
        Showing {first}–{last} of {data.total} profiles{search && <> for “{search}”</>}
      </p>
      <div className="grid">
        {data.results.map((p) => (
          <ProfileCard key={p.id} profile={p} />
        ))}
      </div>
    </>
  );
}
