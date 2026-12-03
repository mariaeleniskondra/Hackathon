
// Run: cd backend; node --test tests/similarity.test.js

const { test, before, after } = require('node:test');
const assert = require('node:assert/strict');

const app = require('../server');
const { pool } = require('../config/db');

let server;
let baseUrl;

before(async () => {
    await new Promise((resolve, reject) => {
        server = app.listen(0, '127.0.0.1', resolve);
        server.once('error', reject);
    });

    baseUrl = `http://127.0.0.1:${server.address().port}`;
});

after(async () => {
    if (server) {
        await new Promise(resolve => server.close(resolve));
    }
});

function sampleRow(overrides = {}) {
    return {
        id: '20',
        name: 'Pixel Works',
        category: 'Business Services',
        location: 'Heraklion',
        similarity_score: 0.86,
        rank_position: 1,
        data_revision: '1',
        computed_revision: '1',
        computed_at: '2026-12-03 15:59:53',
        state_id: 1,
        ...overrides
    };
}

async function request(id) {
    const response = await fetch(
        `${baseUrl}/api/profiles/${id}/similar`
    );

    return {
        status: response.status,
        body: await response.json()
    };
}


// 1. Successful request
test('returns similar profiles for a valid profile ID', async (t) => {
    const mock = t.mock.method(
        pool,
        'execute',
        async () => [[sampleRow()], []]
    );

    const { status, body } = await request('1');

    assert.equal(status, 200);
    assert.equal(body.results.length, 1);
    assert.equal(body.results[0].id, '20');
    assert.equal(body.results[0].name, 'Pixel Works');
    assert.equal(body.results[0].similarity_score, 0.86);
    assert.equal(body.results[0].rank_position, 1);

    assert.equal(body.computed, true);
    assert.equal(body.stale, false);

    assert.equal(mock.mock.callCount(), 1);
    assert.deepEqual(mock.mock.calls[0].arguments[1], ['1']);
});


// 2. Invalid profile IDs
test('rejects invalid profile IDs', async (t) => {
    const mock = t.mock.method(
        pool,
        'execute',
        async () => {
            throw new Error('Database should not be called');
        }
    );

    for (const id of [
        'abc',
        '0',
        '-5',
        '1.5',
        '18446744073709551616'
    ]) {
        const { status, body } = await request(id);

        assert.equal(status, 400);
        assert.equal(body.error, 'Invalid profile ID');
    }

    assert.equal(mock.mock.callCount(), 0);
});


// 3. Profile does not exist
test('returns 404 for a missing profile', async (t) => {
    t.mock.method(
        pool,
        'execute',
        async () => [[], []]
    );

    const { status, body } = await request('999999999');

    assert.equal(status, 404);
    assert.equal(body.error, 'Profile not found');
});


// 4. Stale recommendations
test('marks outdated recommendations as stale', async (t) => {
    t.mock.method(
        pool,
        'execute',
        async () => [[sampleRow({
            data_revision: '2',
            computed_revision: '1'
        })], []]
    );

    const { status, body } = await request('1');

    assert.equal(status, 200);
    assert.equal(body.computed, true);
    assert.equal(body.stale, true);
    assert.equal(body.results.length, 1);
});


// 5. Similarity has never been computed
test('handles similarity that has never been computed', async (t) => {
    t.mock.method(
        pool,
        'execute',
        async () => [[sampleRow({
            id: null,
            computed_revision: null,
            computed_at: null
        })], []]
    );

    const { status, body } = await request('1');

    assert.equal(status, 200);
    assert.equal(body.computed, false);
    assert.equal(body.stale, true);
    assert.deepEqual(body.results, []);
});


// 6. Existing profile without recommendations
test('returns an empty list when no similar profiles exist', async (t) => {
    t.mock.method(
        pool,
        'execute',
        async () => [[sampleRow({
            id: null
        })], []]
    );

    const { status, body } = await request('1');

    assert.equal(status, 200);
    assert.equal(body.computed, true);
    assert.equal(body.stale, false);
    assert.deepEqual(body.results, []);
});


// 7. Missing similarity state
test('handles missing similarity state', async (t) => {
    t.mock.method(
        pool,
        'execute',
        async () => [[sampleRow({
            state_id: null
        })], []]
    );

    const { status } = await request('1');

    assert.equal(status, 500);
});


// 8. Database failure
test('handles database errors', async (t) => {
    t.mock.method(
        pool,
        'execute',
        async () => {
            throw new Error('Simulated database failure');
        }
    );

    const { status } = await request('1');

    assert.equal(status, 500);
});
