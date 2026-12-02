const service = require('../services/sources.service');
const { HttpError } = require('../middleware/errorHandler');

const MAX_LIMIT = 100;

function parsePositiveInt(value, fallback, name) {
  if (value === undefined) return fallback;
  if (!/^\d+$/.test(String(value)) || Number(value) < 1) {
    throw new HttpError(400, `${name} must be a positive integer`);
  }
  return Number(value);
}

async function listSources(req, res, next) {
  try {
    res.json({ results: await service.listSources() });
  } catch (err) {
    next(err);
  }
}

async function sync(req, res, next) {
  try {
    const { source } = req.params;
    const mode = req.body && req.body.mode;
    if (!service.isSyncable(source)) {
      throw new HttpError(400, `Unknown source '${source}'. Allowed: ${Object.keys(service.SYNCABLE_SOURCES).join(', ')}`);
    }
    if (!service.MODES.includes(mode)) {
      throw new HttpError(400, "mode must be 'full' or 'incremental'");
    }
    const result = await service.runSync(source, mode);
    // success and partial: the import finished (200). failed: nothing could be imported (500).
    res.status(result.status === 'failed' ? 500 : 200).json(result);
  } catch (err) {
    next(err);
  }
}

async function listLogs(req, res, next) {
  try {
    const page = parsePositiveInt(req.query.page, 1, 'page');
    const limit = parsePositiveInt(req.query.limit, 20, 'limit');
    if (limit > MAX_LIMIT) throw new HttpError(400, `limit must be at most ${MAX_LIMIT}`);
    const sourceKey = req.query.source;
    if (sourceKey !== undefined && !service.isSyncable(sourceKey)) {
      throw new HttpError(400, `Unknown source '${sourceKey}'`);
    }
    res.json(await service.listLogs({ page, limit, sourceKey }));
  } catch (err) {
    next(err);
  }
}

module.exports = { listSources, sync, listLogs };
