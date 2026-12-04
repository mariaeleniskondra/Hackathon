// Run: cd backend; node --test tests/partners.test.js
// No database connection is required.
// The real Express app is tested with mocked MySQL responses.

const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');

const app = require('../server');
const { pool } = require('../config/db');

let server;
let baseUrl;

const COMPUTED_AT = '2026-12-02 17:08:25.189583';
const ISO_TIMESTAMP = '2026-12-02T17:08:25.189583Z';

before(async () => {
  await new Promise((resolve, reject) => {
    server = app.listen(0, '127.0.0.1', resolve);
    server.once('error', reject);
  });

  baseUrl = `http://127.0.0.1:${server.address().port}`;
});

after(async () => {
  try {
    if (server) {
      await new Promise((resolve, reject) => {
        server.close(err => {
          if (err) reject(err);
          else resolve();
        });
      });
    }
  } finally {
    await pool.end();
  }
});

function makeRow(overrides = {}) {
  return {
    profile_id: 1,
    data_revision: 2,
    computed_revision: 2,
    state_computed_at: COMPUTED_AT,
    latest_sync_status: 'partial',

    partner_id: 367,
    partner_name: 'Vertex Labs 382',
    partner_category: 'Technology',
    partner_location: 'Ioannina',

    match_score: '0.800000',
    matched_skills: '["cybersecurity"]',
    match_reason:
      'Offers cybersecurity; Needs translation which you offer',

    rank_position: 1,
    partner_computed_at: COMPUTED_AT,

    ...overrides,
  };
}

function emptyRow(overrides = {}) {
  return makeRow({
    partner_id: null,
    partner_name: null,
    partner_category: null,
    partner_location: null,
    match_score: null,
    matched_skills: null,
    match_reason: null,
    rank_position: null,
    partner_computed_at: null,
    ...overrides,
  });
}

function mockRows(t, rows) {
  return t.mock.method(
    pool,
    'execute',
    async () => [rows, []]
  );
}

async function requestPartners(id = 1) {
  const response = await fetch(
    `${baseUrl}/api/profiles/${id}/partners`
  );

  const body = await response.json();

  return {
    status: response.status,
    body,
  };
}

// --------------------------------------------------
// Successful responses
// --------------------------------------------------

test('returns partners with correct response structure', async t => {
  const execute = mockRows(t, [makeRow()]);

  const { status, body } = await requestPartners();

  assert.equal(status, 200);
  assert.equal(body.profile_id, 1);
  assert.equal(body.data_revision, 2);
  assert.equal(body.computed_revision, 2);
  assert.equal(body.computed_at, ISO_TIMESTAMP);
  assert.equal(body.stale, false);
  assert.equal(body.partners.length, 1);

  assert.deepEqual(body.partners[0], {
    id: 367,
    name: 'Vertex Labs 382',
    category: 'Technology',
    location: 'Ioannina',
    match_score: 0.8,
    matched_skills: ['cybersecurity'],
    match_reason:
      'Offers cybersecurity; Needs translation which you offer',
    rank_position: 1,
    computed_at: ISO_TIMESTAMP,
    stale: false,
  });

  assert.equal(execute.mock.callCount(), 1);
});

test('preserves ranking and numeric scores', async t => {
  mockRows(t, [
    makeRow(),
    makeRow({
      partner_id: 707,
      partner_name: 'Beam Lab 244',
      match_score: '0.800000',
      rank_position: 2,
    }),
    makeRow({
      partner_id: 355,
      partner_name: 'Nova Labs 370',
      match_score: '0.650000',
      rank_position: 3,
    }),
  ]);

  const { status, body } = await requestPartners();

  assert.equal(status, 200);

  assert.deepEqual(
    body.partners.map(p => p.id),
    [367, 707, 355]
  );

  assert.deepEqual(
    body.partners.map(p => p.rank_position),
    [1, 2, 3]
  );

  assert.deepEqual(
    body.partners.map(p => p.match_score),
    [0.8, 0.8, 0.65]
  );
});

test('uses a parameterized SQL query', async t => {
  const execute = mockRows(t, [makeRow()]);

  const { status } = await requestPartners(1);

  assert.equal(status, 200);

  const [sql, parameters] =
    execute.mock.calls[0].arguments;

  assert.match(sql, /WHERE\s+p\.id\s*=\s*\?/i);

  assert.match(
    sql,
    /ORDER BY\s+pp\.rank_position\s+ASC/i
  );

  assert.deepEqual(parameters, [1]);
});

// --------------------------------------------------
// JSON conversion
// --------------------------------------------------

test('accepts matched_skills already parsed as an array', async t => {
  mockRows(t, [
    makeRow({
      matched_skills: ['cybersecurity', 'sql'],
    }),
  ]);

  const { status, body } = await requestPartners();

  assert.equal(status, 200);

  assert.deepEqual(
    body.partners[0].matched_skills,
    ['cybersecurity', 'sql']
  );
});

test('accepts matched_skills returned as a Buffer', async t => {
  mockRows(t, [
    makeRow({
      matched_skills: Buffer.from('["cybersecurity"]'),
    }),
  ]);

  const { status, body } = await requestPartners();

  assert.equal(status, 200);

  assert.deepEqual(
    body.partners[0].matched_skills,
    ['cybersecurity']
  );
});

test('supports reverse-only matches with empty matched_skills', async t => {
  mockRows(t, [
    makeRow({
      matched_skills: '[]',
      match_reason: 'Needs translation which you offer',
    }),
  ]);

  const { status, body } = await requestPartners();

  assert.equal(status, 200);
  assert.deepEqual(body.partners[0].matched_skills, []);

  assert.equal(
    body.partners[0].match_reason,
    'Needs translation which you offer'
  );
});

// --------------------------------------------------
// Empty results and freshness
// --------------------------------------------------

test('returns an empty array for an existing profile without partners', async t => {
  mockRows(t, [emptyRow()]);

  const { status, body } = await requestPartners();

  assert.equal(status, 200);
  assert.equal(body.profile_id, 1);
  assert.equal(body.stale, false);
  assert.deepEqual(body.partners, []);
});

test('marks results as stale when revisions differ', async t => {
  mockRows(t, [
    makeRow({
      data_revision: 3,
      computed_revision: 2,
    }),
  ]);

  const { status, body } = await requestPartners();

  assert.equal(status, 200);
  assert.equal(body.data_revision, 3);
  assert.equal(body.computed_revision, 2);
  assert.equal(body.stale, true);
  assert.equal(body.partners.length, 1);
  assert.equal(body.partners[0].stale, true);
});

test('handles matchmaking that has never been computed', async t => {
  mockRows(t, [
    emptyRow({
      computed_revision: null,
      state_computed_at: null,
    }),
  ]);

  const { status, body } = await requestPartners();

  assert.equal(status, 200);
  assert.equal(body.computed_revision, null);
  assert.equal(body.computed_at, null);
  assert.equal(body.stale, true);
  assert.deepEqual(body.partners, []);
});

test('marks results as stale when data revision is missing', async t => {
  mockRows(t, [
    makeRow({
      data_revision: null,
    }),
  ]);

  const { status, body } = await requestPartners();

  assert.equal(status, 200);
  assert.equal(body.stale, true);
  assert.equal(body.partners[0].stale, true);
});

test('marks results as stale when computed_at is missing', async t => {
  mockRows(t, [
    makeRow({
      state_computed_at: null,
    }),
  ]);

  const { status, body } = await requestPartners();

  assert.equal(status, 200);
  assert.equal(body.computed_at, null);
  assert.equal(body.stale, true);
});

for (const syncStatus of ['running', 'failed']) {
  test(`marks results as stale during ${syncStatus} sync`, async t => {
    mockRows(t, [
      makeRow({
        latest_sync_status: syncStatus,
      }),
    ]);

    const { status, body } = await requestPartners();

    assert.equal(status, 200);
    assert.equal(body.stale, true);
    assert.equal(body.partners[0].stale, true);
  });
}

for (const syncStatus of ['success', 'partial', null]) {
  test(`accepts current results with sync status ${syncStatus}`, async t => {
    mockRows(t, [
      makeRow({
        latest_sync_status: syncStatus,
      }),
    ]);

    const { status, body } = await requestPartners();

    assert.equal(status, 200);
    assert.equal(body.stale, false);
  });
}

// --------------------------------------------------
// Missing profile and invalid IDs
// --------------------------------------------------

test('returns 404 for a nonexistent profile', async t => {
  mockRows(t, []);

  const { status, body } =
    await requestPartners(999999);

  assert.equal(status, 404);

  assert.deepEqual(body, {
    error: 'Profile not found',
  });
});

for (const id of [
  'abc',
  '0',
  '-1',
  '1.5',
  '1e3',
  '9007199254740992',
]) {
  test(`rejects invalid profile ID ${id}`, async t => {
    const execute = t.mock.method(
      pool,
      'execute',
      async () => {
        throw new Error('Database should not be called');
      }
    );

    const { status, body } =
      await requestPartners(id);

    assert.equal(status, 400);

    assert.deepEqual(body, {
      error: 'id must be a positive integer',
    });

    assert.equal(execute.mock.callCount(), 0);
  });
}

// --------------------------------------------------
// Error handling
// --------------------------------------------------

test('returns a safe 500 response on database failure', async t => {
  t.mock.method(console, 'error', () => {});

  t.mock.method(pool, 'execute', async () => {
    throw new Error('Simulated database failure');
  });

  const { status, body } = await requestPartners();

  assert.equal(status, 500);

  assert.deepEqual(body, {
    error: 'Internal server error',
  });
});

test('returns 500 for malformed matched_skills JSON', async t => {
  t.mock.method(console, 'error', () => {});

  mockRows(t, [
    makeRow({
      matched_skills: 'invalid-json',
    }),
  ]);

  const { status, body } = await requestPartners();

  assert.equal(status, 500);

  assert.deepEqual(body, {
    error: 'Internal server error',
  });
});

test('returns 500 when matched_skills is not an array', async t => {
  t.mock.method(console, 'error', () => {});

  mockRows(t, [
    makeRow({
      matched_skills: '{"skill":"cybersecurity"}',
    }),
  ]);

  const { status, body } = await requestPartners();

  assert.equal(status, 500);

  assert.deepEqual(body, {
    error: 'Internal server error',
  });
});