import { Link as RouterLink } from 'react-router-dom';

export default function NotFound() {
  return (
    <section className="panel">
      <h1>Page not found</h1>
      <RouterLink className="back-link" to="/">Back to search</RouterLink>
    </section>
  );
}
