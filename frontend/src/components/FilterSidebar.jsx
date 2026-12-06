import { createElement } from 'react';

// The dropdowns for the filters, shown next to the results.
// options: what GET /api/filters returned, e.g. { types: [{ value: 'SME', count: 478 }], ... }
// values:  the filters chosen now, e.g. { type: 'SME', location: '' }
// onChange(name, value) is called when a dropdown changes; onClear() resets all filters.
const FILTERS = [
  { name: 'type', label: 'Profile type', optionsKey: 'types' },
  { name: 'category', label: 'Category', optionsKey: 'categories' },
  { name: 'location', label: 'Location', optionsKey: 'locations' },
  { name: 'skill', label: 'Skill', optionsKey: 'skills' },
  { name: 'source', label: 'Source', optionsKey: 'sources' },
];

// A dropdown is written with createElement('select', ...) instead of a JSX tag.
// It renders exactly the same; it is only written differently.
function Dropdown({ name, label, value, choices, onChange }) {
  const optionList = [
    createElement('option', { key: '', value: '' }, `All (${label.toLowerCase()})`),
    ...choices.map((c) => createElement('option', { key: c.value, value: c.value }, `${c.value} (${c.count})`)),
  ];
  return (
    <label className="filter">
      <span>{label}</span>
      {createElement(
        'select',
        { name, value, 'aria-describedby': 'filter-counts', onChange: (e) => onChange(name, e.target.value) },
        optionList
      )}
    </label>
  );
}

export default function FilterSidebar({ options, error, values, onChange, onClear }) {
  const anyActive = FILTERS.some((f) => values[f.name]);

  return (
    <aside className="filters">
      <h2>Filters</h2>
      {error && <p className="state error" role="alert">Could not load filters.</p>}
      {!options && !error && <p className="state muted" role="status">Loading filters…</p>}
      {options && <p className="filter-note muted small" id="filter-counts">Option counts are directory-wide.</p>}
      {options && (
        <div className="filter-fields">
          {FILTERS.map((f) => (
            <Dropdown
              key={f.name}
              name={f.name}
              label={f.label}
              value={values[f.name] || ''}
              choices={options[f.optionsKey] || []}
              onChange={onChange}
            />
          ))}
        </div>
      )}
      {anyActive && (
        <button type="button" className="secondary" onClick={onClear}>
          Clear filters
        </button>
      )}
    </aside>
  );
}
