
const express = require('express');
const controller = require('../controllers/partners.controller');

// Mounted at /api/profiles in server.js
const router = express.Router();

router.get('/:id/partners', controller.getPartners);

module.exports = router;
