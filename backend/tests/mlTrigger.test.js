// Run:  cd backend && node --test tests/*.test.js
// ML run after profile changes: debounced, never started twice at once.
// No database, no Python: the trigger and the profile service are mocked.
const { test, beforeEach, afterEach, mock } = require('node:test');
const assert = require('node:assert/strict');
const express = require('express');

const mlTrigger = require('../services/mlTrigger.service');
const service = require('../services/profiles.service');
const { HttpError, notFound, errorHandler } = require('../middleware/errorHandler');

const quiet = () => {};
const flush = () => new Promise((resolve) => setImmediate(resolve));

// ---- the scheduler -------------------------------------------------------

test('many quick changes give ONE run, after the last change', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const run = mock.fn(async () => ({ ml_run: { started: true, log: 'logs/ml/x.log' } }));
  const { schedule } = mlTrigger.createMlScheduler({ delayMs: 5000, run, log: quiet });

  schedule('a');
  t.mock.timers.tick(4000);
  schedule('b'); // restarts the 5 s wait
  t.mock.timers.tick(4000);
  schedule('c');
  t.mock.timers.tick(4999);
  assert.equal(run.mock.callCount(), 0);

  t.mock.timers.tick(1);
  await flush();
  assert.equal(run.mock.callCount(), 1);
});

test('a change while a start is in progress waits for it, then runs once more', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  let finish;
  let active = 0;
  let maxActive = 0;
  const run = mock.fn(() => {
    active += 1;
    maxActive = Math.max(maxActive, active);
    return new Promise((resolve) => {
      finish = () => { active -= 1; resolve({ ml_run: null }); };
    });
  });
  const { schedule } = mlTrigger.createMlScheduler({ delayMs: 1000, run, log: quiet });

  schedule('first');
  t.mock.timers.tick(1000);
  assert.equal(run.mock.callCount(), 1);

  schedule('second'); // the first start has not finished yet
  t.mock.timers.tick(1000);
  assert.equal(run.mock.callCount(), 1); // not started in parallel

  finish();
  await flush();
  t.mock.timers.tick(1000);
  assert.equal(run.mock.callCount(), 2);
  finish();
  await flush();
  assert.equal(maxActive, 1);
});

test('a failing trigger is logged and does not stop later runs', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const errors = mock.method(console, 'error', quiet);
  const run = mock.fn(async () => { throw new Error('python3 not found'); });
  const { schedule } = mlTrigger.createMlScheduler({ delayMs: 10, run, log: quiet });

  schedule('a');
  t.mock.timers.tick(10);
  await flush();
  assert.match(errors.mock.calls[0].arguments[0], /python3 not found/);

  schedule('b');
  t.mock.timers.tick(10);
  await flush();
  assert.equal(run.mock.callCount(), 2);
});

test('the result is logged', async (t) => {
  t.mock.timers.enable({ apis: ['setTimeout'] });
  const lines = [];
  const run = async () => ({ ml_run: { started: true, log: 'logs/ml/x.log' } });
  const { schedule } = mlTrigger.createMlScheduler({ delayMs: 10, run, log: (l) => lines.push(l) });

  schedule('profile 7 updated');
  t.mock.timers.tick(10);
  await flush();
  assert.deepEqual(lines, ['[ml] profile 7 updated: ML run in 0.01s', '[ml] ML run started, log: logs/ml/x.log']);
});

// ---- the CRUD API calls it ------------------------------------------------

let server;
let base;
let scheduled;

beforeEach(async () => {
  mock.method(console, 'error', quiet);
  scheduled = mock.method(mlTrigger, 'scheduleMlRun', quiet);
  const app = express();
  app.use(express.json());
  app.use('/api/profiles', require('../routes/profiles.routes'));
  app.use(notFound);
  app.use(errorHandler);
  await new Promise((resolve) => { server = app.listen(0, resolve); });
  base = `http://127.0.0.1:${server.address().port}/api/profiles`;
});

afterEach(async () => {
  mock.restoreAll();
  await new Promise((resolve) => server.close(resolve));
});

const body = {
  name: 'Test Studio', type: 'Freelancer', description: 'x', category: 'Design',
  location: 'Patras', profile_url: 'https://example.com', skills: [], services: [],
  products: [], needs: [],
};
const send = (method, url, data) => fetch(`${base}${url}`, {
  method, headers: { 'Content-Type': 'application/json' },
  body: data === undefined ? undefined : JSON.stringify(data),
});

test('create, update and delete each schedule an ML run', async () => {
  mock.method(service, 'createProfile', async () => ({ id: 41 }));
  mock.method(service, 'updateProfile', async (id) => ({ id }));
  mock.method(service, 'deleteProfile', async () => {});

  assert.equal((await send('POST', '/', body)).status, 201);
  assert.equal((await send('PUT', '/41', body)).status, 200);
  assert.equal((await send('DELETE', '/41')).status, 204);

  assert.deepEqual(scheduled.mock.calls.map((c) => c.arguments[0]),
    ['profile 41 created', 'profile 41 updated', 'profile 41 deleted']);
});

test('reading, invalid input and unknown ids schedule nothing', async () => {
  mock.method(service, 'getProfile', async (id) => ({ id }));
  mock.method(service, 'deleteProfile', async (id) => { throw new HttpError(404, `Profile ${id} not found`); });

  assert.equal((await send('GET', '/41')).status, 200);
  assert.equal((await send('POST', '/', { ...body, name: '' })).status, 400);
  assert.equal((await send('DELETE', '/999')).status, 404);

  assert.equal(scheduled.mock.callCount(), 0);
});
