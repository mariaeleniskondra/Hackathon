// Run:  cd backend && node --test tests/*.test.js
// Uses mocks: no database and no Python needed.
const { test, beforeEach, afterEach, mock } = require('node:test');
const assert = require('node:assert/strict');
const path = require('path');
const childProcess = require('child_process');
const express = require('express');

const { pool } = require('../config/db');
const { notFound, errorHandler } = require('../middleware/errorHandler');

const SYNC_SCRIPT = path.resolve(__dirname, '..', '..', 'connectors', 'sync.py');

let server;
let base;

beforeEach(async () => {
  mock.method(console, 'error', () => {}); // errorHandler logs 5xx
  const app = express();
  app.use(express.json());
  app.use('/api', require('../routes/sources.routes'));
  app.use(notFound);
  app.use(errorHandler);
  await new Promise((resolve) => {
    server = app.listen(0, resolve);
  });
  base = `http://127.0.0.1:${server.address().port}/api`;
});

afterEach(async () => {
  mock.restoreAll();
  await new Promise((resolve) => server.close(resolve));
});

const postSync = (source, body) =>
  fetch(`${base}/sync/${source}`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: body === undefined ? undefined : JSON.stringify(body),
  });

function mockPython({ error = null, stdout = '', stderr = '' }) {
  return mock.method(childProcess, 'execFile', (file, args, options, callback) =>
    callback(error, stdout, stderr));
}

const okResult = {
  status: 'success', log_id: 7, mode: 'full', source: 'Platform A',
  inserted: 5, updated: 0, skipped: 0, failed: 0, exit_code: 0,
};

test('GET /sources lists sources with last sync and syncable flag', async () => {
  mock.method(pool, 'query', async () => [[
    { id: 1, name: 'Platform A', source_url: 'https://a', profile_count: 478,
      log_id: 3, log_mode: 'full', log_status: 'partial',
      log_started_at: '2026-11-30 16:00:00', log_finished_at: '2026-11-30 16:00:05' },
    { id: 3, name: 'Manual', source_url: null, profile_count: 0,
      log_id: null, log_mode: null, log_status: null,
      log_started_at: null, log_finished_at: null },
  ]]);
  const res = await fetch(`${base}/sources`);
  const body = await res.json();
  assert.equal(res.status, 200);
  assert.equal(body.results[0].key, 'platform_a');
  assert.equal(body.results[0].syncable, true);
  assert.equal(body.results[0].last_sync.finished_at, '2026-11-30T16:00:05Z');
  assert.equal(body.results[1].syncable, false);
  assert.equal(body.results[1].last_sync, null);
});

test('POST /sync rejects unknown source, bad or missing mode (400, Python not started)', async () => {
  const exec = mockPython({ stdout: JSON.stringify(okResult) });
  for (const [source, body] of [
    ['platform_z', { mode: 'full' }],
    ['constructor', { mode: 'full' }],
    ['platform_a', { mode: 'sometimes' }],
    ['platform_a', {}],
    ['platform_a', undefined],
  ]) {
    const res = await postSync(source, body);
    assert.equal(res.status, 400, `${source} ${JSON.stringify(body)}`);
    assert.ok((await res.json()).error);
  }
  assert.equal(exec.mock.callCount(), 0);
});

test('POST /sync runs sync.py with an argument array and no shell', async () => {
  const exec = mockPython({ stdout: JSON.stringify(okResult) });
  const res = await postSync('platform_a', { mode: 'full' });
  const body = await res.json();
  assert.equal(res.status, 200);
  assert.equal(body.status, 'success');
  assert.equal(body.inserted, 5);
  assert.equal('exit_code' in body, false);

  const [file, args, options] = exec.mock.calls[0].arguments;
  assert.equal(file, process.env.PYTHON_BIN || 'python3');
  assert.deepEqual(args, [SYNC_SCRIPT, '--source', 'platform_a', '--mode', 'full']);
  assert.equal(options.shell, undefined);
});

test('POST /sync returns 200 for a partial sync', async () => {
  mockPython({ stdout: JSON.stringify({ ...okResult, status: 'partial', failed: 22 }) });
  const res = await postSync('platform_a', { mode: 'incremental' });
  assert.equal(res.status, 200);
  assert.equal((await res.json()).status, 'partial');
});

test('POST /sync returns 409 when another sync is running', async () => {
  mockPython({
    error: Object.assign(new Error('exit 3'), { code: 3 }),
    stdout: JSON.stringify({ status: 'busy', exit_code: 3, error: 'another sync is already running' }),
  });
  const res = await postSync('platform_a', { mode: 'full' });
  assert.equal(res.status, 409);
  assert.match((await res.json()).error, /already running/);
});

test('POST /sync returns 500 with the result when the sync failed', async () => {
  mockPython({
    error: Object.assign(new Error('exit 1'), { code: 1 }),
    stdout: JSON.stringify({ ...okResult, status: 'failed', exit_code: 1,
      error_summary: 'FileNotFoundError: nope.json' }),
  });
  const res = await postSync('platform_a', { mode: 'full' });
  const body = await res.json();
  assert.equal(res.status, 500);
  assert.equal(body.status, 'failed');
  assert.match(body.error_summary, /FileNotFoundError/);
});

test('POST /sync hides crash details from the client', async () => {
  mockPython({
    error: Object.assign(new Error('exit 1'), { code: 1 }),
    stderr: 'Traceback (most recent call last): secret path /Users/x',
  });
  const res = await postSync('platform_a', { mode: 'full' });
  const body = await res.json();
  assert.equal(res.status, 500);
  assert.deepEqual(body, { error: 'Internal server error' });
});

test('POST /sync returns 500 when Python is not installed', async () => {
  mockPython({ error: Object.assign(new Error('spawn'), { code: 'ENOENT' }) });
  const res = await postSync('platform_a', { mode: 'full' });
  assert.equal(res.status, 500);
});

test('GET /sync/logs validates its query', async () => {
  const query = mock.method(pool, 'query', async () => [[]]);
  for (const qs of ['limit=0', 'limit=101', 'limit=abc', 'page=-1', 'source=nope']) {
    const res = await fetch(`${base}/sync/logs?${qs}`);
    assert.equal(res.status, 400, qs);
  }
  assert.equal(query.mock.callCount(), 0);
});

test('GET /sync/logs paginates and filters by source', async () => {
  const query = mock.method(pool, 'query', async (sql) =>
    sql.includes('COUNT(*)')
      ? [[{ total: 45 }]]
      : [[{ id: 9, source: 'Platform A', mode: 'full', status: 'partial', inserted: 1,
            updated: 0, skipped: 0, failed: 2, started_at: '2026-11-30 16:00:00',
            finished_at: '2026-11-30 16:00:02', error_summary: '2 record(s) rejected' }]]);
  const res = await fetch(`${base}/sync/logs?source=platform_a&limit=20&page=2`);
  const body = await res.json();
  assert.equal(res.status, 200);
  assert.deepEqual([body.page, body.limit, body.total, body.totalPages], [2, 20, 45, 3]);
  assert.equal(body.results[0].started_at, '2026-11-30T16:00:00Z');

  const [rowsSql, rowsParams] = query.mock.calls[1].arguments;
  assert.match(rowsSql, /ORDER BY l\.id DESC/);
  assert.deepEqual(rowsParams, ['Platform A', 20, 20]);
});

test('GET /sync/logs works without filters', async () => {
  mock.method(pool, 'query', async (sql) =>
    sql.includes('COUNT(*)') ? [[{ total: 0 }]] : [[]]);
  const res = await fetch(`${base}/sync/logs`);
  const body = await res.json();
  assert.deepEqual(body, { results: [], page: 1, limit: 20, total: 0, totalPages: 0 });
});
