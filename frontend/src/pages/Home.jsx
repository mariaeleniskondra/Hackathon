import { useCallback, useState } from 'react';
import ProfileCard from '../components/ProfileCard.jsx';
import SearchBar from '../components/SearchBar.jsx';
import { fetchProfiles } from '../services/profilesApi.js';
import useApi from '../services/useApi.js';

const PAGE_SIZE = 12;

export default function Home() {
  const [search, setSearch] = useState('');
  const [page, setPage] = useState(1);

  const { data, loading, error } = useApi(
    (signal) => fetchProfiles({ search, page, limit: PAGE_SIZE }, { signal }),
    [search, page]
  );

  // A new search always starts again from page 1.
  const onSearch = useCallback((text) => {
    setSearch(text);
    setPage(1);
  }, []);

  return (
    <section>
      <h1>Find businesses and professionals</h1>
      <SearchBar value={search} onSearch={onSearch} />

      {loading && <p className="muted">Loading profiles…</p>}
      {error && <p className="error">Could not load profiles: {error.message}</p>}
      {data && data.results.length === 0 && <p className="muted">No profiles match your search.</p>}

      {data && data.results.length > 0 && (
        <>
          <p className="muted">
            {data.total} profiles{search && <> for “{search}”</>}
          </p>
          <div className="grid">
            {data.results.map((p) => (
              <ProfileCard key={p.id} profile={p} />
            ))}
          </div>
          <div className="pager">
            <button disabled={page <= 1} onClick={() => setPage(page - 1)}>
              Previous
            </button>
            <span>
              Page {data.page} of {data.totalPages}
            </span>
            <button disabled={page >= data.totalPages} onClick={() => setPage(page + 1)}>
              Next
            </button>
          </div>
        </>
      )}
    </section>
  );
}
