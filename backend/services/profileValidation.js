// Validation of the JSON body for POST and PUT /api/profiles.
// Returns { ok, errors, value } where value is the cleaned profile.
const { cleanText } = require('./taxonomy');

const TYPES = ['SME', 'Young Entrepreneur', 'Freelancer'];
const LIST_FIELDS = ['skills', 'services', 'products', 'needs'];
const MAX_LEN = { name: 255, category: 100, location: 100, profile_url: 500, description: 5000 };
const MAX_ITEMS = 50;
const MAX_TERM_LEN = 150;

function validateProfileInput(body) {
  const errors = [];
  if (!body || typeof body !== 'object' || Array.isArray(body)) {
    return { ok: false, errors: ['body must be a JSON object'], value: null };
  }

  const value = {
    name: cleanText(body.name),
    type: cleanText(body.type),
    description: cleanText(body.description) || null,
    category: cleanText(body.category) || null,
    location: cleanText(body.location) || null,
    profile_url: cleanText(body.profile_url) || null,
  };

  if (!value.name) errors.push('name is required');
  if (!TYPES.includes(value.type)) errors.push(`type must be one of: ${TYPES.join(', ')}`);

  for (const [field, limit] of Object.entries(MAX_LEN)) {
    if (value[field] && value[field].length > limit) {
      errors.push(`${field} must be at most ${limit} characters`);
    }
  }

  if (value.profile_url) {
    let ok = false;
    try {
      const url = new URL(value.profile_url);
      ok = url.protocol === 'http:' || url.protocol === 'https:';
    } catch {
      ok = false;
    }
    if (!ok) errors.push('profile_url must be a valid http(s) URL');
  }

  for (const field of LIST_FIELDS) {
    const list = body[field] === undefined || body[field] === null ? [] : body[field];
    if (!Array.isArray(list)) {
      errors.push(`${field} must be an array`);
      continue;
    }
    if (list.length > MAX_ITEMS) errors.push(`${field} must have at most ${MAX_ITEMS} items`);
    if (!list.every((item) => typeof item === 'string')) {
      errors.push(`${field} must contain only strings`);
    } else if (list.some((item) => item.length > MAX_TERM_LEN)) {
      errors.push(`${field} items must be at most ${MAX_TERM_LEN} characters`);
    }
    value[field] = list;
  }

  return { ok: errors.length === 0, errors, value };
}

module.exports = { validateProfileInput, TYPES };
