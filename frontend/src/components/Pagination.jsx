// Page buttons: Previous, a few page numbers around the current one, Next.
// Example for page 7 of 40:  Previous  1 … 5 6 [7] 8 9 … 40  Next
function pageNumbers(page, totalPages) {
  const pages = new Set([1, totalPages]);
  for (let p = page - 2; p <= page + 2; p += 1) {
    if (p >= 1 && p <= totalPages) pages.add(p);
  }
  const sorted = [...pages].sort((a, b) => a - b);
  const withGaps = [];
  sorted.forEach((p, i) => {
    if (i > 0 && p - sorted[i - 1] > 1) withGaps.push('gap-' + p);
    withGaps.push(p);
  });
  return withGaps;
}

export default function Pagination({ page, totalPages, onPageChange }) {
  if (!totalPages || totalPages <= 1) return null;

  return (
    <nav className="pager" aria-label="Pagination">
      <button disabled={page <= 1} onClick={() => onPageChange(page - 1)}>
        Previous
      </button>
      {pageNumbers(page, totalPages).map((p) =>
        typeof p === 'string' ? (
          <span key={p} className="muted" aria-hidden="true">…</span>
        ) : (
          <button
            key={p}
            className={p === page ? 'page current' : 'page'}
            aria-label={`Page ${p}`}
            aria-current={p === page ? 'page' : undefined}
            onClick={() => onPageChange(p)}
          >
            {p}
          </button>
        )
      )}
      <button disabled={page >= totalPages} onClick={() => onPageChange(page + 1)}>
        Next
      </button>
    </nav>
  );
}
