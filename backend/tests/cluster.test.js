// Run: cd backend; node --test tests/cluster.test.js
// No database connection is required.
// The real Express app is tested with mocked MySQL responses.

const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');

const app = require('../server');
const { pool } = require('../config/db');

let server;
let baseUrl;

const COMPUTED_AT = '2026-12-04 18:01:12.538893';
const ISO_TIMESTAMP = '2026-12-04T18:01:12.538893Z';
const SILHOUETTE = 0.31319515499015654;


// ==================================================
// Test server lifecycle
// ==================================================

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


// ==================================================
// Test helpers
// ==================================================

function makeRow(overrides = {}) {
  return {
    profile_id: 1,
    data_revision: 2,
    computed_revision: 2,
    state_computed_at: COMPUTED_AT,

    selected_k: 5,
    silhouette_score: SILHOUETTE,

    latest_sync_status: 'partial',

    cluster_id: 3,
    cluster_label: 'Business Services',
    cluster_size: 189,

    ...overrides,
  };
}

function emptyRow(overrides = {}) {
  return makeRow({
    cluster_id: null,
    cluster_label: null,
    cluster_size: null,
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

async function requestCluster(id = 1) {
  const response = await fetch(
    `${baseUrl}/api/profiles/${id}/cluster`
  );

  const body = await response.json();

  return {
    status: response.status,
    body,
  };
}

function assertUnassigned(body) {
  assert.equal(body.assigned, false);
  assert.equal(body.cluster_id, null);
  assert.equal(body.cluster_label, null);
  assert.equal(body.cluster_size, null);
}


// ==================================================
// Successful responses
// ==================================================

test('returns cluster with correct response structure', async t => {
  const execute = mockRows(t, [makeRow()]);

  const { status, body } = await requestCluster();

  assert.equal(status, 200);

  assert.deepEqual(body, {
    profile_id: 1,
    data_revision: 2,
    computed_revision: 2,
    computed_at: ISO_TIMESTAMP,

    computed: true,
    stale: false,
    assigned: true,

    cluster_id: 3,
    cluster_label: 'Business Services',
    cluster_size: 189,

    selected_k: 5,
    silhouette_score: SILHOUETTE,
  });

  assert.equal(execute.mock.callCount(), 1);
});


const clusterCases = [
  {
    profileId: 8,
    clusterId: 0,
    label: 'Design',
    size: 182,
  },
  {
    profileId: 2,
    clusterId: 1,
    label: 'Technology',
    size: 179,
  },
  {
    profileId: 9,
    clusterId: 2,
    label: 'Data & Analytics',
    size: 196,
  },
  {
    profileId: 1,
    clusterId: 3,
    label: 'Business Services',
    size: 189,
  },
  {
    profileId: 5,
    clusterId: 4,
    label: 'Marketing',
    size: 203,
  },
];

for (const item of clusterCases) {
  test(`returns cluster ${item.clusterId}: ${item.label}`, async t => {
    mockRows(t, [
      makeRow({
        profile_id: item.profileId,
        cluster_id: item.clusterId,
        cluster_label: item.label,
        cluster_size: item.size,
      }),
    ]);

    const { status, body } =
      await requestCluster(item.profileId);

    assert.equal(status, 200);
    assert.equal(body.profile_id, item.profileId);

    assert.equal(body.computed, true);
    assert.equal(body.assigned, true);
    assert.equal(body.stale, false);

    assert.equal(body.cluster_id, item.clusterId);
    assert.equal(body.cluster_label, item.label);
    assert.equal(body.cluster_size, item.size);
  });
}


test('converts numeric database strings to numbers', async t => {
  mockRows(t, [
    makeRow({
      profile_id: '8',
      data_revision: '2',
      computed_revision: '2',
      cluster_id: '0',
      cluster_label: 'Design',
      cluster_size: '182',
      selected_k: '5',
      silhouette_score: String(SILHOUETTE),
    }),
  ]);

  const { status, body } = await requestCluster(8);

  assert.equal(status, 200);

  assert.equal(body.profile_id, 8);
  assert.equal(body.data_revision, 2);
  assert.equal(body.computed_revision, 2);
  assert.equal(body.cluster_id, 0);
  assert.equal(body.cluster_size, 182);
  assert.equal(body.selected_k, 5);
  assert.equal(body.silhouette_score, SILHOUETTE);

  assert.equal(body.assigned, true);
  assert.equal(body.stale, false);
});


test('converts a JavaScript Date to an ISO timestamp', async t => {
  mockRows(t, [
    makeRow({
      state_computed_at: new Date(
        '2026-12-04T18:01:12.538Z'
      ),
    }),
  ]);

  const { status, body } = await requestCluster();

  assert.equal(status, 200);

  assert.equal(
    body.computed_at,
    '2026-12-04T18:01:12.538Z'
  );
});


test('preserves a negative silhouette score', async t => {
  mockRows(t, [
    makeRow({
      silhouette_score: -0.15,
    }),
  ]);

  const { status, body } = await requestCluster();

  assert.equal(status, 200);
  assert.equal(body.silhouette_score, -0.15);
});


test('preserves a zero silhouette score', async t => {
  mockRows(t, [
    makeRow({
      silhouette_score: 0,
    }),
  ]);

  const { status, body } = await requestCluster();

  assert.equal(status, 200);
  assert.equal(body.silhouette_score, 0);
});


// ==================================================
// SQL contract
// ==================================================

test('uses a parameterized SQL query', async t => {
  const execute = mockRows(t, [makeRow()]);

  const { status } = await requestCluster(1);

  assert.equal(status, 200);
  assert.equal(execute.mock.callCount(), 1);

  const [sql, parameters] =
    execute.mock.calls[0].arguments;

  assert.match(sql, /WHERE\s+p\.id\s*=\s*\?/i);

  assert.deepEqual(parameters, [1]);
});


test('joins assignments to the published clustering revision', async t => {
  const execute = mockRows(t, [makeRow()]);

  const { status } = await requestCluster();

  assert.equal(status, 200);

  const [sql] = execute.mock.calls[0].arguments;

  assert.match(
    sql,
    /LEFT JOIN\s+cluster_assignments\s+ca/i
  );

  assert.match(
    sql,
    /ca\.profile_id\s*=\s*p\.id/i
  );

  assert.match(
    sql,
    /ca\.data_revision\s*=\s*cs\.computed_revision/i
  );

  assert.match(
    sql,
    /LEFT JOIN\s+clustering_state\s+cs/i
  );

  assert.match(
    sql,
    /LEFT JOIN\s+ml_state\s+ms/i
  );
});


test('checks the latest synchronization status', async t => {
  const execute = mockRows(t, [makeRow()]);

  const { status } = await requestCluster();

  assert.equal(status, 200);

  const [sql] = execute.mock.calls[0].arguments;

  assert.match(
    sql,
    /SELECT\s+status\s+FROM\s+sync_logs\s+ORDER BY\s+id\s+DESC\s+LIMIT\s+1/i
  );
});


// ==================================================
// Empty results and computation state
// ==================================================

test('handles an existing profile without a cluster', async t => {
  mockRows(t, [emptyRow()]);

  const { status, body } = await requestCluster();

  assert.equal(status, 200);

  assert.equal(body.profile_id, 1);
  assert.equal(body.computed, true);
  assert.equal(body.stale, false);

  assertUnassigned(body);

  assert.equal(body.selected_k, 5);
  assert.equal(body.silhouette_score, SILHOUETTE);
});


test('handles clustering that has never been computed', async t => {
  mockRows(t, [
    emptyRow({
      computed_revision: null,
      state_computed_at: null,
      selected_k: null,
      silhouette_score: null,
    }),
  ]);

  const { status, body } = await requestCluster();

  assert.equal(status, 200);

  assert.equal(body.computed, false);
  assert.equal(body.stale, true);

  assert.equal(body.computed_revision, null);
  assert.equal(body.computed_at, null);

  assertUnassigned(body);

  assert.equal(body.selected_k, null);
  assert.equal(body.silhouette_score, null);
});


test('handles a missing clustering state row', async t => {
  mockRows(t, [
    emptyRow({
      computed_revision: null,
      state_computed_at: null,
      selected_k: null,
      silhouette_score: null,
    }),
  ]);

  const { status, body } = await requestCluster();

  assert.equal(status, 200);
  assert.equal(body.data_revision, 2);
  assert.equal(body.computed, false);
  assert.equal(body.stale, true);

  assertUnassigned(body);
});


test('handles missing computed_at metadata', async t => {
  mockRows(t, [
    makeRow({
      state_computed_at: null,
    }),
  ]);

  const { status, body } = await requestCluster();

  assert.equal(status, 200);

  assert.equal(body.computed_at, null);
  assert.equal(body.computed, false);
  assert.equal(body.stale, true);

  assertUnassigned(body);

  assert.equal(body.selected_k, null);
  assert.equal(body.silhouette_score, null);
});


test('handles missing computed_revision metadata', async t => {
  mockRows(t, [
    emptyRow({
      computed_revision: null,
    }),
  ]);

  const { status, body } = await requestCluster();

  assert.equal(status, 200);

  assert.equal(body.computed_revision, null);
  assert.equal(body.computed, false);
  assert.equal(body.stale, true);

  assertUnassigned(body);
});


test('handles missing optional model metadata', async t => {
  mockRows(t, [
    makeRow({
      selected_k: null,
      silhouette_score: null,
    }),
  ]);

  const { status, body } = await requestCluster();

  assert.equal(status, 200);

  assert.equal(body.computed, true);
  assert.equal(body.assigned, true);
  assert.equal(body.stale, false);

  assert.equal(body.selected_k, null);
  assert.equal(body.silhouette_score, null);
});


// ==================================================
// Revision tracking and freshness
// ==================================================

test('marks results as stale when revisions differ', async t => {
  mockRows(t, [
    makeRow({
      data_revision: 3,
      computed_revision: 2,
    }),
  ]);

  const { status, body } = await requestCluster();

  assert.equal(status, 200);

  assert.equal(body.data_revision, 3);
  assert.equal(body.computed_revision, 2);

  assert.equal(body.computed, true);
  assert.equal(body.assigned, true);
  assert.equal(body.stale, true);

  assert.equal(body.cluster_id, 3);
  assert.equal(body.cluster_label, 'Business Services');
  assert.equal(body.cluster_size, 189);
});


test('marks results as stale when data revision is missing', async t => {
  mockRows(t, [
    makeRow({
      data_revision: null,
    }),
  ]);

  const { status, body } = await requestCluster();

  assert.equal(status, 200);

  assert.equal(body.data_revision, null);
  assert.equal(body.computed, true);
  assert.equal(body.assigned, true);
  assert.equal(body.stale, true);
});


test('handles a stale profile without a cluster assignment', async t => {
  mockRows(t, [
    emptyRow({
      data_revision: 3,
      computed_revision: 2,
    }),
  ]);

  const { status, body } = await requestCluster();

  assert.equal(status, 200);

  assert.equal(body.computed, true);
  assert.equal(body.stale, true);

  assertUnassigned(body);
});


for (const syncStatus of ['running', 'failed']) {
  test(`marks results as stale during ${syncStatus} sync`, async t => {
    mockRows(t, [
      makeRow({
        latest_sync_status: syncStatus,
      }),
    ]);

    const { status, body } = await requestCluster();

    assert.equal(status, 200);

    assert.equal(body.computed, true);
    assert.equal(body.assigned, true);
    assert.equal(body.stale, true);
  });
}


for (const syncStatus of ['success', 'partial', null]) {
  test(`accepts current results with sync status ${syncStatus}`, async t => {
    mockRows(t, [
      makeRow({
        latest_sync_status: syncStatus,
      }),
    ]);

    const { status, body } = await requestCluster();

    assert.equal(status, 200);

    assert.equal(body.computed, true);
    assert.equal(body.assigned, true);
    assert.equal(body.stale, false);
  });
}


// ==================================================
// Missing profiles and invalid IDs
// ==================================================

test('returns 404 for a nonexistent profile', async t => {
  mockRows(t, []);

  const { status, body } =
    await requestCluster(999999);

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
        throw new Error(
          'Database should not be called'
        );
      }
    );

    const { status, body } =
      await requestCluster(id);

    assert.equal(status, 400);

    assert.deepEqual(body, {
      error: 'id must be a positive integer',
    });

    assert.equal(execute.mock.callCount(), 0);
  });
}


// ==================================================
// Error handling
// ==================================================

test('returns a safe 500 response on database failure', async t => {
  t.mock.method(console, 'error', () => {});

  t.mock.method(pool, 'execute', async () => {
    throw new Error('Simulated database failure');
  });

  const { status, body } = await requestCluster();

  assert.equal(status, 500);

  assert.deepEqual(body, {
    error: 'Internal server error',
  });
});