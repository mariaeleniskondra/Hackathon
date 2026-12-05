const express = require('express');
const controller = require('../controllers/cluster.controller');

// Mounted at /api/profiles in server.js
const router = express.Router();

router.get('/:id/cluster', controller.getCluster);

module.exports = router;