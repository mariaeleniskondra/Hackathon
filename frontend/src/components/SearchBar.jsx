import { createElement, useEffect, useState } from 'react';

// Search box that waits until the user stops typing for `delay` ms
// and only then calls onSearch, so we do not call the API on every key press.
export default function SearchBar({ value, onSearch, delay = 300 }) {
  const [text, setText] = useState(value);
  const [lastValue, setLastValue] = useState(value);

  // If the search changes from outside (e.g. the Back button), show it in the box.
  if (value !== lastValue) {
    setLastValue(value);
    setText(value);
  }

  useEffect(() => {
    const trimmed = text.trim();
    if (trimmed === value) return undefined;
    const timer = setTimeout(() => onSearch(trimmed), delay);
    return () => clearTimeout(timer);
  }, [text, value, onSearch, delay]);

  return (
    <div className="search-form">
      {createElement('input', {
        type: 'search',
        placeholder: 'Search by name, keyword, skill or service',
        value: text,
        onChange: (e) => setText(e.target.value),
        'aria-label': 'Search profiles',
      })}
      {text && (
        <button type="button" onClick={() => setText('')}>
          Clear
        </button>
      )}
    </div>
  );
}