const express = require('express');
const controller = require('../controllers/sources.controller');

// Mounted at /api in server.js:  app.use('/api', require('./routes/sources.routes'));
const router = express.Router();

router.get('/sources', controller.listSources);
router.get('/sync/logs', controller.listLogs);
router.post('/sync/:source', controller.sync);

module.exports = router;
