import { Routes, Route } from 'react-router-dom';
import Navbar from './components/Navbar.jsx';
import Home from './pages/Home.jsx';
import ProfileDetails from './pages/ProfileDetails.jsx';
import NotFound from './pages/NotFound.jsx';
import SyncPage from './pages/SyncPage.jsx';

export default function App() {
  return (
    <div className="app">
      <Navbar />
      <main className="container">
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
