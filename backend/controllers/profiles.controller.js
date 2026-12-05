const service = require('../services/profiles.service');
const { validateProfileInput, TYPES } = require('../services/profileValidation');
const { cleanText, normalizeTermList } = require('../services/taxonomy');
const { HttpError } = require('../middleware/errorHandler');
const mlTrigger = require('../services/mlTrigger.service');

const MAX_LIMIT = 100;

function parsePositiveInt(value, fallback, name) {
  if (value === undefined) return fallback;
  if (!/^\d+$/.test(String(value)) || Number(value) < 1) {
    throw new HttpError(400, `${name} must be a positive integer`);
  }
  return Number(value);
}

function parseId(req) {
  return parsePositiveInt(req.params.id, undefined, 'id');
}

function validatedBody(req) {
  const { ok, errors, value } = validateProfileInput(req.body);
  if (!ok) throw new HttpError(400, errors.join('; '));
  return value;
}

// Text filters from the query string: trimmed, empty -> not used, max 100 characters.
const FILTER_NAMES = ['search', 'type', 'category', 'location', 'skill', 'source'];

function parseFilters(query) {
  const filters = {};
  for (const name of FILTER_NAMES) {
    const value = query[name];
    if (value === undefined) continue;
    if (typeof value !== 'string') throw new HttpError(400, `${name} must be given once`);
    const text = cleanText(value);
    if (text.length > 100) throw new HttpError(400, `${name} must be at most 100 characters`);
    if (text) filters[name] = text;
  }
  if (filters.type && !TYPES.includes(filters.type)) {
    throw new HttpError(400, `type must be one of: ${TYPES.join(', ')}`);
  }
  // "web dev" -> "Web Development", the same way terms are stored.
  if (filters.skill) {
    const [term] = normalizeTermList([filters.skill]);
    filters.skill = term.name;
  }
  return filters;
}

async function list(req, res, next) {
  try {
    const page = parsePositiveInt(req.query.page, 1, 'page');
    const limit = parsePositiveInt(req.query.limit, 20, 'limit');
    if (limit > MAX_LIMIT) throw new HttpError(400, `limit must be at most ${MAX_LIMIT}`);
    const filters = parseFilters(req.query);
    res.json(await service.listProfiles({ page, limit, filters }));
  } catch (err) {
    next(err);
  }
}

async function getOne(req, res, next) {
  try {
    res.json(await service.getProfile(parseId(req)));
  } catch (err) {
    next(err);
  }
}

async function create(req, res, next) {
  try {
    const profile = await service.createProfile(validatedBody(req));
    mlTrigger.scheduleMlRun(`profile ${profile.id} created`);
    res.status(201).location(`/api/profiles/${profile.id}`).json(profile);
  } catch (err) {
    next(err);
  }
}

async function update(req, res, next) {
  try {
    const id = parseId(req);
    const profile = await service.updateProfile(id, validatedBody(req));
    mlTrigger.scheduleMlRun(`profile ${id} updated`);
    res.json(profile);
  } catch (err) {
    next(err);
  }
}

async function remove(req, res, next) {
  try {
    const id = parseId(req);
    await service.deleteProfile(id);
    mlTrigger.scheduleMlRun(`profile ${id} deleted`);
    res.status(204).end();
  } catch (err) {
    next(err);
  }
}

module.exports = { list, getOne, create, update, remove };
