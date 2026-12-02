import { Link as RouterLink } from 'react-router-dom';

export default function NotFound() {
  return (
    <section>
      <h1>Page not found</h1>
      <RouterLink to="/">Back to search</RouterLink>
    </section>
  );
}
