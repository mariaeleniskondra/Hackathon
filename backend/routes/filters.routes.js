const express = require('express');
const { getFilterOptions } = require('../services/filters.service');

// Mounted at /api/filters in server.js
// GET /api/filters -> { types, categories, locations, sources, skills }
const router = express.Router();

router.get('/', async (req, res, next) => {
  try {
    res.json(await getFilterOptions());
  } catch (err) {
    next(err);
  }
});

module.exports = router;