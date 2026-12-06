import { Link as RouterLink, NavLink, useMatch } from 'react-router-dom';

export default function Navbar() {
  const isProfile = useMatch('/profiles/:id');

  return (
    <header className="sidebar">
      <RouterLink to="/" className="brand">
        <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.7" strokeLinecap="round" aria-hidden="true">
          <path d="M5 2c0 5 14 6 14 10S5 17 5 22M19 2c0 5-14 6-14 10s14 5 14 10M8 5h8M7 12h10M8 19h8" />
        </svg>
        Smart Helix
      </RouterLink>
      <nav aria-label="Main navigation">
        <NavLink to="/" end className={isProfile ? 'section-active' : undefined}>
          <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.7" strokeLinecap="round" aria-hidden="true">
            <circle cx="10.5" cy="10.5" r="5.5" />
            <path d="m15 15 4 4" />
          </svg>
          Explore Profiles
        </NavLink>
        <NavLink to="/sync">
          <svg viewBox="0 0 24 24" fill="none" stroke="currentColor" strokeWidth="1.7" strokeLinecap="round" strokeLinejoin="round" aria-hidden="true">
            <path d="M4 8h16l-4-4M20 16H4l4 4" />
          </svg>
          Data Sync
        </NavLink>
      </nav>
    </header>
  );
}
