const path = require('path');
const childProcess = require('child_process');
const { pool } = require('../config/db');
const { HttpError } = require('../middleware/errorHandler');

const ROOT_DIR = path.resolve(__dirname, '..', '..');
const SYNC_SCRIPT = path.join(ROOT_DIR, 'connectors', 'sync.py');
const SYNC_TIMEOUT_MS = 10 * 60 * 1000;

// Allowlist: URL key -> source name in the `sources` table.
// Keep in sync with SOURCES in connectors/sync.py (add platform_b there first).
const SYNCABLE_SOURCES = { platform_a: 'Platform A', platform_b: 'Platform B' };
const MODES = ['full', 'incremental'];

const isSyncable = (key) => Object.prototype.hasOwnProperty.call(SYNCABLE_SOURCES, key);

// MySQL DATETIME columns hold UTC; dateStrings gives 'YYYY-MM-DD HH:MM:SS'.
function toIso(value) {
  if (!value) return null;
  const text = String(value);
  return /^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}/.test(text)
    ? `${text.slice(0, 19).replace(' ', 'T')}Z`
    : text;
}

function keyForName(name) {
  const entry = Object.entries(SYNCABLE_SOURCES).find(([, n]) => n === name);
  return entry ? entry[0] : null;
}

async function listSources() {
  const [rows] = await pool.query(
    `SELECT s.source_id AS id, s.name, s.source_url,
            (SELECT COUNT(*) FROM profiles p WHERE p.source_id = s.source_id) AS profile_count,
            l.id AS log_id, l.mode AS log_mode, l.status AS log_status,
            l.started_at AS log_started_at, l.finished_at AS log_finished_at
       FROM sources s
       LEFT JOIN sync_logs l
         ON l.id = (SELECT MAX(id) FROM sync_logs WHERE source_id = s.source_id)
      ORDER BY s.source_id`
  );
  return rows.map((row) => {
    const key = keyForName(row.name);
    return {
      id: row.id,
      key,
      name: row.name,
      source_url: row.source_url,
      syncable: key !== null,
      profile_count: Number(row.profile_count),
      last_sync: row.log_id === null ? null : {
        id: row.log_id,
        mode: row.log_mode,
        status: row.log_status,
        started_at: toIso(row.log_started_at),
        finished_at: toIso(row.log_finished_at),
      },
    };
  });
}

async function listLogs({ page, limit, sourceKey }) {
  const where = sourceKey ? 'WHERE s.name = ?' : '';
  const filterParams = sourceKey ? [SYNCABLE_SOURCES[sourceKey]] : [];

  const [[countRow]] = await pool.query(
    `SELECT COUNT(*) AS total FROM sync_logs l JOIN sources s ON s.source_id = l.source_id ${where}`,
    filterParams
  );
  const total = Number(countRow.total);

  const [rows] = await pool.query(
    `SELECT l.id, s.name AS source, l.mode, l.status, l.inserted, l.updated,
            l.skipped, l.failed, l.started_at, l.finished_at, l.error_summary
       FROM sync_logs l JOIN sources s ON s.source_id = l.source_id
       ${where}
      ORDER BY l.id DESC
      LIMIT ? OFFSET ?`,
    [...filterParams, limit, (page - 1) * limit]
  );

  return {
    results: rows.map((row) => ({
      ...row,
      started_at: toIso(row.started_at),
      finished_at: toIso(row.finished_at),
    })),
    page,
    limit,
    total,
    totalPages: Math.ceil(total / limit),
  };
}

function execSync(args) {
  const python = process.env.PYTHON_BIN || 'python3';
  return new Promise((resolve) => {
    // execFile with an argument array: no shell, no string building.
    childProcess.execFile(
      python,
      [SYNC_SCRIPT, ...args],
      { cwd: ROOT_DIR, timeout: SYNC_TIMEOUT_MS, maxBuffer: 1024 * 1024, env: process.env },
      (error, stdout, stderr) => resolve({ python, error, stdout: stdout || '', stderr: stderr || '' })
    );
  });
}

// Runs connectors/sync.py. Returns the sync result (status success / partial / failed).
// Throws HttpError(409) if another sync is running, a plain Error if the process itself broke.
async function runSync(sourceKey, mode) {
  const { python, error, stdout, stderr } = await execSync(['--source', sourceKey, '--mode', mode]);

  if (error && error.code === 'ENOENT') {
    throw new Error(`Python executable not found: '${python}' (set PYTHON_BIN in backend/.env)`);
  }
  if (error && error.killed) {
    throw new Error(`sync timed out after ${SYNC_TIMEOUT_MS / 1000}s`);
  }

  let result = null;
  try {
    result = JSON.parse(stdout);
  } catch (parseError) {
    result = null;
  }
  if (!result || typeof result.status !== 'string') {
    console.error('sync process crashed:', stderr.trim() || '(no stderr)');
    throw new Error('sync process crashed');
  }
  if (result.status === 'busy') {
    throw new HttpError(409, 'A sync is already running');
  }
  delete result.exit_code;
  return result;
}

module.exports = {
  SYNCABLE_SOURCES, MODES, isSyncable, listSources, listLogs, runSync,
};
