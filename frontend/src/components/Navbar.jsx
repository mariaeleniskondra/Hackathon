import { Link as RouterLink, NavLink } from 'react-router-dom';

export default function Navbar() {
  return (
    <header className="navbar">
      <div className="container navbar-inner">
        <RouterLink to="/" className="brand">Smart Helix</RouterLink>
        <nav>
          <NavLink to="/" end>Search</NavLink>
          <NavLink to="/sync">Sync</NavLink>
        </nav>
      </div>
    </header>
  );
}
