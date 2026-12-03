import { useCallback } from 'react';
import { useSearchParams } from 'react-router-dom';
import SearchBar from '../components/SearchBar.jsx';
import FilterSidebar from '../components/FilterSidebar.jsx';
import ProfileList from '../components/ProfileList.jsx';
import Pagination from '../components/Pagination.jsx';
import { fetchFilters, fetchProfiles } from '../services/profilesApi.js';
import useApi from '../services/useApi.js';

const PAGE_SIZE = 12;
const FILTER_NAMES = ['type', 'category', 'location', 'skill', 'source'];

// The search, the filters and the page all live in the URL, e.g.
//   /?search=python&location=Patras&page=2
// so a search can be bookmarked or shared, and the Back button works.
export default function Home() {
  const [params, setParams] = useSearchParams();

  const search = params.get('search') || '';
  const page = Math.max(1, Number(params.get('page')) || 1);
  const filters = {};
  for (const name of FILTER_NAMES) filters[name] = params.get(name) || '';

  // The key changes whenever anything in the URL changes -> the list is loaded again.
  const queryKey = params.toString();

  const { data, loading, error } = useApi(
    (signal) => fetchProfiles({ search, ...filters, page, limit: PAGE_SIZE }, { signal }),
    [queryKey]
  );
  const { data: filterOptions, error: filterError } = useApi((signal) => fetchFilters({ signal }), []);

  // Changes one value in the URL. Any change of search or filter goes back to page 1.
  const updateParam = useCallback(
    (name, value) => {
      setParams((current) => {
        const next = new URLSearchParams(current);
        if (value) next.set(name, value);
        else next.delete(name);
        if (name !== 'page') next.delete('page');
        return next;
      });
    },
    [setParams]
  );

  const onSearch = useCallback((text) => updateParam('search', text), [updateParam]);

  const clearFilters = () => {
    setParams((current) => {
      const next = new URLSearchParams();
      if (current.get('search')) next.set('search', current.get('search'));
      return next;
    });
  };

  return (
    <section>
      <h1>Find businesses and professionals</h1>
      <SearchBar value={search} onSearch={onSearch} />

      <div className="search-layout">
        <div>
          <FilterSidebar options={filterOptions} values={filters} onChange={updateParam} onClear={clearFilters} />
          {filterError && <p className="error small">Could not load filters.</p>}
        </div>

        <div>
          <ProfileList data={data} loading={loading} error={error} search={search} />
          {data && (
            <Pagination
              page={data.page}
              totalPages={data.totalPages}
              onPageChange={(p) => {
                updateParam('page', String(p));
                window.scrollTo({ top: 0, behavior: 'smooth' });
              }}
            />
          )}
        </div>
      </div>
    </section>
  );
}

