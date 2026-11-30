import { useState } from 'react';
import ProfileCard from '../components/ProfileCard.jsx';
import { fetchProfiles } from '../services/profilesApi.js';
import useApi from '../services/useApi.js';

const TextBox = 'input';

export default function Home() {
  const [input, setInput] = useState('');
  const [search, setSearch] = useState('');
  const [page, setPage] = useState(1);

  const { data, loading, error } = useApi(
    (signal) => fetchProfiles({ search, page, limit: 12 }, { signal }),
    [search, page]
  );

  function onSubmit(e) {
    e.preventDefault();
    setPage(1);
    setSearch(input.trim());
  }

  return (
    <section>
      <h1>Find businesses and professionals</h1>
      <form className="search-form" onSubmit={onSubmit}>
        <TextBox
          type="search"
          placeholder="Name, keyword, skill or service"
          value={input}
          onChange={(e) => setInput(e.target.value)}
          aria-label="Search profiles"
        />
        <button type="submit">Search</button>
      </form>

      {loading && <p className="muted">Loading profiles…</p>}
      {error && <p className="error">Could not load profiles: {error.message}</p>}
      {data && data.results.length === 0 && <p className="muted">No profiles match your search.</p>}

      {data && data.results.length > 0 && (
        <>
          <p className="muted">{data.total} profiles</p>
          <div className="grid">
            {data.results.map((p) => (
              <ProfileCard key={p.id} profile={p} />
            ))}
          </div>
          <div className="pager">
            <button disabled={page <= 1} onClick={() => setPage(page - 1)}>Previous</button>
            <span>Page {data.page} of {data.totalPages}</span>
            <button disabled={page >= data.totalPages} onClick={() => setPage(page + 1)}>Next</button>
          </div>
        </>
      )}
    </section>
  );
}
