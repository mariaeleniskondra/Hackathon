require('dotenv').config();

const express = require('express');
const cors = require('cors');
const { notFound, errorHandler } = require('./middleware/errorHandler');

const app = express();

app.use(express.json({ limit: '1mb' }));
app.use(cors({ origin: (process.env.CORS_ORIGIN || 'http://localhost:5173').split(',') }));

app.use('/api/health', require('./routes/health.routes'));
app.use('/api/profiles', require('./routes/profiles.routes')); // Ioanna
app.use('/api/filters', require('./routes/filters.routes')); // Ioanna
app.use('/api', require('./routes/sources.routes')); // Marifylli
app.use('/api/profiles', require('./routes/similarity.routes')); // Milena
app.use('/api/profiles', require('./routes/partners.routes'));
app.use('/api/profiles', require('./routes/cluster.routes'));

app.use(notFound);
app.use(errorHandler);

const PORT = Number(process.env.PORT) || 5000;

if (require.main === module) {
  app.listen(PORT, () => console.log(`API listening on http://localhost:${PORT}`));
}

module.exports = app;