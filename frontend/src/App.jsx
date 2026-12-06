import { Routes, Route } from 'react-router-dom';
import Navbar from './components/Navbar.jsx';
import Home from './pages/Home.jsx';
import ProfileDetails from './pages/ProfileDetails.jsx';
import NotFound from './pages/NotFound.jsx';
import SyncPage from './pages/SyncPage.jsx';

export default function App() {
  return (
    <div className="app">
      <a className="skip-link" href="#main-content">Skip to content</a>
      <Navbar />
      <main id="main-content" className="container" tabIndex={-1}>
        <Routes>
          <Route path="/" element={<Home />} />
          <Route path="/profiles/:id" element={<ProfileDetails />} />
          <Route path="/sync" element={<SyncPage />} />
          <Route path="*" element={<NotFound />} />
        </Routes>
      </main>
    </div>
  );
}
