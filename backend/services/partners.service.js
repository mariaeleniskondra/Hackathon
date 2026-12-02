const { pool } = require('../config/db');
const { HttpError } = require('../middleware/errorHandler');

function toIso(value) {
  if (value == null) return null;

  if (value instanceof Date) {
    return value.toISOString();
  }

  return String(value).replace(' ', 'T') + 'Z';
}

function parseMatchedSkills(value) {
  if (Buffer.isBuffer(value)) {
    value = value.toString('utf8');
  }

  if (typeof value === 'string') {
    value = JSON.parse(value);
  }

  if (!Array.isArray(value)) {
    throw new Error('Invalid matched_skills data');
  }

  return value;
}

async function getPartners(profileId) {
  const [rows] = await pool.execute(
    `
    SELECT
      p.id AS profile_id,
      ms.data_revision,
      mms.computed_revision,
      mms.computed_at AS state_computed_at,

      (
        SELECT status
        FROM sync_logs
        ORDER BY id DESC
        LIMIT 1
      ) AS latest_sync_status,

      pp.partner_id,
      partner.name AS partner_name,
      partner.category AS partner_category,
      partner.location AS partner_location,
      pp.match_score,
      pp.matched_skills,
      pp.match_reason,
      pp.rank_position,
      pp.computed_at AS partner_computed_at

    FROM profiles p

    LEFT JOIN ml_state ms
      ON ms.id = 1

    LEFT JOIN matchmaking_state mms
      ON mms.id = 1

    LEFT JOIN potential_partners pp
      ON pp.profile_id = p.id
      AND pp.data_revision = mms.computed_revision

    LEFT JOIN profiles partner
      ON partner.id = pp.partner_id

    WHERE p.id = ?

    ORDER BY pp.rank_position ASC
    `,
    [profileId]
  );

  if (rows.length === 0) {
    throw new HttpError(404, 'Profile not found');
  }

  const state = rows[0];

  const dataRevision =
    state.data_revision == null
      ? null
      : Number(state.data_revision);

  const computedRevision =
    state.computed_revision == null
      ? null
      : Number(state.computed_revision);

  const stale =
    dataRevision === null ||
    computedRevision === null ||
    state.state_computed_at == null ||
    dataRevision !== computedRevision ||
    ['running', 'failed'].includes(
      state.latest_sync_status
    );

  const partners = rows
    .filter(row => row.partner_id != null)
    .map(row => ({
      id: Number(row.partner_id),
      name: row.partner_name,
      category: row.partner_category,
      location: row.partner_location,
      match_score: Number(row.match_score),
      matched_skills: parseMatchedSkills(
        row.matched_skills
      ),
      match_reason: row.match_reason,
      rank_position: Number(row.rank_position),
      computed_at: toIso(row.partner_computed_at),
      stale,
    }));

  return {
    profile_id: Number(state.profile_id),
    data_revision: dataRevision,
    computed_revision: computedRevision,
    computed_at: toIso(state.state_computed_at),
    stale,
    partners,
  };
}

module.exports = { getPartners };