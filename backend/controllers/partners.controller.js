
const service = require('../services/partners.service');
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

async function getPartners(req, res, next) {
  try {
    const id = parseId(req);

    const result = await service.getPartners(id);

    res.json(result);
  } catch (err) {
    next(err);
  }
}

module.exports = { getPartners };
