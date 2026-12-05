const { pool } = require('../config/db');
const { HttpError } = require('../middleware/errorHandler');

function toIso(value) {
  if (value == null) return null;

  if (value instanceof Date) {
    return value.toISOString();
  }

  return String(value).replace(' ', 'T') + 'Z';
}

async function getCluster(profileId) {
  const [rows] = await pool.execute(
    `
    SELECT
      p.id AS profile_id,
      ms.data_revision,

      cs.computed_revision,
      cs.computed_at AS state_computed_at,
      cs.selected_k,
      cs.silhouette_score,

      (
        SELECT status
        FROM sync_logs
        ORDER BY id DESC
        LIMIT 1
      ) AS latest_sync_status,

      ca.cluster_id,
      ca.cluster_label,
      ca.cluster_size

    FROM profiles p

    LEFT JOIN ml_state ms
      ON ms.id = 1

    LEFT JOIN clustering_state cs
      ON cs.id = 1

    LEFT JOIN cluster_assignments ca
      ON ca.profile_id = p.id
      AND ca.data_revision = cs.computed_revision

    WHERE p.id = ?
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

  const computed =
    computedRevision !== null &&
    state.state_computed_at != null;

  const stale =
    !computed ||
    dataRevision === null ||
    dataRevision !== computedRevision ||
    ['running', 'failed'].includes(
      state.latest_sync_status
    );

  const assigned =
    computed && state.cluster_id != null;

  return {
    profile_id: Number(state.profile_id),

    data_revision: dataRevision,
    computed_revision: computedRevision,
    computed_at: toIso(state.state_computed_at),

    computed,
    stale,
    assigned,

    cluster_id:
      assigned
        ? Number(state.cluster_id)
        : null,

    cluster_label:
      assigned
        ? state.cluster_label
        : null,

    cluster_size:
      assigned
        ? Number(state.cluster_size)
        : null,

    selected_k:
      computed && state.selected_k != null
        ? Number(state.selected_k)
        : null,

    silhouette_score:
      computed && state.silhouette_score != null
        ? Number(state.silhouette_score)
        : null,
  };
}

module.exports = { getCluster };