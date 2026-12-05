const service = require('../services/cluster.service');
const { HttpError } = require('../middleware/errorHandler');

function parseId(req) {
  const value = req.params.id;
  const id = Number(value);

  if (
    !/^\d+$/.test(String(value)) ||
    !Number.isSafeInteger(id) ||
    id < 1
  ) {
    throw new HttpError(
      400,
      'id must be a positive integer'
    );
  }

  return id;
}

async function getCluster(req, res, next) {
  try {
    const id = parseId(req);

    const result = await service.getCluster(id);

    res.json(result);
  } catch (err) {
    next(err);
  }
}

module.exports = { getCluster };