const service = require('../services/profiles.service');
const { validateProfileInput } = require('../services/profileValidation');
const { HttpError } = require('../middleware/errorHandler');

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

async function list(req, res, next) {
  try {
    const page = parsePositiveInt(req.query.page, 1, 'page');
    const limit = parsePositiveInt(req.query.limit, 20, 'limit');
    if (limit > MAX_LIMIT) throw new HttpError(400, `limit must be at most ${MAX_LIMIT}`);
    res.json(await service.listProfiles({ page, limit }));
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
    res.status(201).location(`/api/profiles/${profile.id}`).json(profile);
  } catch (err) {
    next(err);
  }
}

async function update(req, res, next) {
  try {
    const id = parseId(req);
    res.json(await service.updateProfile(id, validatedBody(req)));
  } catch (err) {
    next(err);
  }
}

async function remove(req, res, next) {
  try {
    await service.deleteProfile(parseId(req));
    res.status(204).end();
  } catch (err) {
    next(err);
  }
}

module.exports = { list, getOne, create, update, remove };