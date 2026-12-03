const express = require('express');
const { checkConnection } = require('../config/db');

const router = express.Router();

router.get('/', async (req, res) => {
  let database = 'ok';
  try {
    await checkConnection();
  } catch (err) {
    database = `unavailable: ${err.code || err.message}`;
  }
  res.json({ status: 'ok', database, time: new Date().toISOString() });
});

module.exports = router;
