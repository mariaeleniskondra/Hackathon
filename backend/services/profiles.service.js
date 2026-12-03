// Database access for profiles: list, read, create, update, delete.
// All queries use ? placeholders (never string concatenation of user input).
const crypto = require('crypto');
const { pool } = require('../config/db');
const { HttpError } = require('../middleware/errorHandler');
const { normalizeTermList } = require('./taxonomy');

const MANUAL_SOURCE = 'Manual';

// Fixed whitelist: role -> link table (never user input).
const ROLE_TABLES = {
  skills: 'profile_skills',
  services: 'profile_services',
  products: 'profile_products',
  needs: 'profile_needs',
};

// MySQL DATETIME (UTC) 'YYYY-MM-DD HH:MM:SS' -> ISO 8601 'YYYY-MM-DDTHH:MM:SSZ'
function toIso(value) {
  if (!value) return null;
  const text = String(value);
  return /^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}/.test(text) ? `${text.slice(0, 19).replace(' ', 'T')}Z` : text;
}

const PROFILE_COLUMNS = `
  p.id, p.external_id, p.name, p.type, p.description, p.category, p.location,
  p.profile_url, p.updated_at, p.source_id, s.name AS source, s.source_url`;

// Adds skills/services/products/needs arrays to a list of profile rows (4 queries in total).
async function attachTerms(conn, rows) {
  const byId = new Map();
  for (const row of rows) {
    row.updated_at = toIso(row.updated_at);
    for (const role of Object.keys(ROLE_TABLES)) row[role] = [];
    byId.set(Number(row.id), row);
  }
  if (rows.length === 0) return rows;
  const ids = [...byId.keys()];
  for (const [role, table] of Object.entries(ROLE_TABLES)) {
    const [links] = await conn.query(
      `SELECT l.profile_id, t.name FROM ${table} l JOIN terms t ON t.term_id = l.term_id
        WHERE l.profile_id IN (?) ORDER BY t.name`,
      [ids]
    );
    for (const link of links) byId.get(Number(link.profile_id))[role].push(link.name);
  }
  return rows;
}

// Escape % and _ so the user's text is matched literally inside LIKE.
function likePattern(text) {
  return `%${text.replace(/[\\%_]/g, (c) => `\\${c}`)}%`;
}

// Builds "WHERE ..." + params from the filters. Every filter is combined with AND.
// Term filters use EXISTS, so a profile never appears twice and COUNT(*) is exact.
function buildWhere(filters) {
  const clauses = [];
  const params = [];

  if (filters.search) {
    const like = likePattern(filters.search);
    const termMatch = ['profile_skills', 'profile_services', 'profile_products']
      .map((table) => `EXISTS (SELECT 1 FROM ${table} l JOIN terms t ON t.term_id = l.term_id
                                WHERE l.profile_id = p.id AND t.name LIKE ?)`)
      .join(' OR ');
    clauses.push(`(p.name LIKE ? OR p.description LIKE ? OR ${termMatch})`);
    params.push(like, like, like, like, like);
  }
  if (filters.type) {
    clauses.push('p.type = ?');
    params.push(filters.type);
  }
  if (filters.category) {
    clauses.push('p.category = ?');
    params.push(filters.category);
  }
  if (filters.location) {
    clauses.push('p.location = ?');
    params.push(filters.location);
  }
  if (filters.source) {
    clauses.push('s.name = ?');
    params.push(filters.source);
  }
  if (filters.skill) {
    clauses.push(`EXISTS (SELECT 1 FROM profile_skills l JOIN terms t ON t.term_id = l.term_id
                          WHERE l.profile_id = p.id AND t.name = ?)`);
    params.push(filters.skill);
  }

  return { where: clauses.length ? `WHERE ${clauses.join(' AND ')}` : '', params };
}

async function listProfiles({ page, limit, filters = {} }) {
  const { where, params } = buildWhere(filters);
  const [[countRow]] = await pool.query(
    `SELECT COUNT(*) AS total FROM profiles p JOIN sources s ON s.source_id = p.source_id ${where}`,
    params
  );
  const total = Number(countRow.total);
  const [rows] = await pool.query(
    `SELECT ${PROFILE_COLUMNS}
       FROM profiles p JOIN sources s ON s.source_id = p.source_id
      ${where}
      ORDER BY p.name, p.id
      LIMIT ? OFFSET ?`,
    [...params, limit, (page - 1) * limit]
  );
  await attachTerms(pool, rows);
  return { results: rows, page, limit, total, totalPages: Math.ceil(total / limit) };
}

async function getProfile(id, conn = pool) {
  const [rows] = await conn.query(
    `SELECT ${PROFILE_COLUMNS}
       FROM profiles p JOIN sources s ON s.source_id = p.source_id
      WHERE p.id = ?`,
    [id]
  );
  if (rows.length === 0) throw new HttpError(404, `Profile ${id} not found`);
  await attachTerms(conn, rows);
  return rows[0];
}

async function getTermId(conn, term) {
  // Insert the term if it is new; an existing term keeps its is_canonical flag.
  const [result] = await conn.query(
    `INSERT INTO terms (name, is_canonical) VALUES (?, ?)
     ON DUPLICATE KEY UPDATE term_id = LAST_INSERT_ID(term_id)`,
    [term.name, term.isCanonical ? 1 : 0]
  );
  return result.insertId;
}

async function replaceTerms(conn, profileId, profile) {
  for (const [role, table] of Object.entries(ROLE_TABLES)) {
    await conn.query(`DELETE FROM ${table} WHERE profile_id = ?`, [profileId]);
    for (const term of normalizeTermList(profile[role])) {
      const termId = await getTermId(conn, term);
      await conn.query(`INSERT IGNORE INTO ${table} (profile_id, term_id) VALUES (?, ?)`, [profileId, termId]);
    }
  }
}

async function bumpDataRevision(conn) {
  await conn.query('UPDATE ml_state SET data_revision = data_revision + 1 WHERE id = 1');
}

// Runs fn(conn) inside one transaction: commit on success, rollback on any error.
async function inTransaction(fn) {
  const conn = await pool.getConnection();
  try {
    await conn.beginTransaction();
    const result = await fn(conn);
    await conn.commit();
    return result;
  } catch (err) {
    await conn.rollback();
    throw err;
  } finally {
    conn.release();
  }
}

// New profiles always belong to the "Manual" source and get a UUID external_id.
async function createProfile(profile) {
  return inTransaction(async (conn) => {
    const [[source]] = await conn.query('SELECT source_id FROM sources WHERE name = ?', [MANUAL_SOURCE]);
    if (!source) throw new HttpError(500, "Source 'Manual' is missing. Did you run seed.sql?");
    const [result] = await conn.query(
      `INSERT INTO profiles (source_id, external_id, name, type, description, category,
                             location, profile_url, content_hash, updated_at)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, NULL, UTC_TIMESTAMP())`,
      [source.source_id, crypto.randomUUID(), profile.name, profile.type, profile.description,
        profile.category, profile.location, profile.profile_url]
    );
    await replaceTerms(conn, result.insertId, profile);
    await bumpDataRevision(conn);
    return getProfile(result.insertId, conn);
  });
}

// Full replacement of the editable fields. content_hash is cleared, so the
// next FULL sync of an imported profile restores the source's data
// (an incremental sync keeps the manual edit, because it is newer).
async function updateProfile(id, profile) {
  return inTransaction(async (conn) => {
    const [result] = await conn.query(
      `UPDATE profiles SET name = ?, type = ?, description = ?, category = ?, location = ?,
              profile_url = ?, content_hash = NULL, updated_at = UTC_TIMESTAMP()
        WHERE id = ?`,
      [profile.name, profile.type, profile.description, profile.category, profile.location,
        profile.profile_url, id]
    );
    if (result.affectedRows === 0) throw new HttpError(404, `Profile ${id} not found`);
    await replaceTerms(conn, id, profile);
    await bumpDataRevision(conn);
    return getProfile(id, conn);
  });
}

// ON DELETE CASCADE removes the profile's term links (and ML results).
async function deleteProfile(id) {
  return inTransaction(async (conn) => {
    const [result] = await conn.query('DELETE FROM profiles WHERE id = ?', [id]);
    if (result.affectedRows === 0) throw new HttpError(404, `Profile ${id} not found`);
    await bumpDataRevision(conn);
  });
}

module.exports = { listProfiles, getProfile, createProfile, updateProfile, deleteProfile };
