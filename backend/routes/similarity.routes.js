
const express = require('express');

const controller = require(
    '../controllers/similarity.controller'
);

const router = express.Router();

router.get('/:id/similar', controller.getSimilar);

module.exports = router;
