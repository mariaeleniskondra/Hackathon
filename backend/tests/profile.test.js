// Run:  cd backend; node --test
// No database needed: tests the input validation and the term normalization.
const { test } = require('node:test');
const assert = require('node:assert/strict');

const { validateProfileInput } = require('../services/profileValidation');
const { normalizeTermList, cleanText } = require('../services/taxonomy');

const good = () => ({
  name: '  Test   Studio ',
  type: 'Freelancer',
  description: 'We design things.',
  category: 'Design',
  location: 'Patras',
  profile_url: 'https://example.com/me',
  skills: ['Figma'],
  services: ['web dev'],
  products: [],
  needs: ['online marketing'],
});

test('a valid profile passes and text is cleaned', () => {
  const { ok, errors, value } = validateProfileInput(good());
  assert.equal(ok, true, errors.join('; '));
  assert.equal(value.name, 'Test Studio');
});

test('missing lists become empty arrays', () => {
  const body = good();
  delete body.products;
  body.needs = null;
  const { ok, value } = validateProfileInput(body);
  assert.equal(ok, true);
  assert.deepEqual(value.products, []);
  assert.deepEqual(value.needs, []);
});

for (const [label, change, message] of [
  ['empty name', { name: '   ' }, 'name is required'],
  ['unknown type', { type: 'Robot' }, 'type must be one of'],
  ['lowercase type', { type: 'sme' }, 'type must be one of'],
  ['list as string', { skills: 'Python' }, 'skills must be an array'],
  ['numbers in list', { needs: [1, 2] }, 'needs must contain only strings'],
  ['javascript url', { profile_url: 'javascript:alert(1)' }, 'profile_url'],
  ['not a url', { profile_url: 'hello' }, 'profile_url'],
  ['name too long', { name: 'x'.repeat(256) }, 'name must be at most 255'],
]) {
  test(`rejects ${label}`, () => {
    const { ok, errors } = validateProfileInput({ ...good(), ...change });
    assert.equal(ok, false);
    assert.match(errors.join('; '), new RegExp(message.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')));
  });
}

test('rejects a body that is not an object', () => {
  assert.equal(validateProfileInput(null).ok, false);
  assert.equal(validateProfileInput([1, 2]).ok, false);
});

test('terms are mapped to canonical names like in Python', () => {
  const terms = normalizeTermList(['web dev', ' Web   Development ', 'ONLINE MARKETING', 'Quantum Knitting', '']);
  assert.deepEqual(terms, [
    { name: 'Digital Marketing', isCanonical: true },
    { name: 'Quantum Knitting', isCanonical: false },
    { name: 'Web Development', isCanonical: true },
  ]);
});

test('cleanText trims and collapses spaces', () => {
  assert.equal(cleanText('  a   b  '), 'a b');
  assert.equal(cleanText(null), '');
});
