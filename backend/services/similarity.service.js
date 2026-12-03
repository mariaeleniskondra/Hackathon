
const { pool } = require('../config/db');

async function getSimilarProfiles(profileId) {
    const sql = `
        SELECT
            CAST(p2.id AS CHAR) AS id,
            p2.name,
            p2.category,
            p2.location,
            sp.similarity_score,
            sp.rank_position,
            CAST(ms.data_revision AS CHAR) AS data_revision,
            CAST(ss.computed_revision AS CHAR) AS computed_revision,
            ss.computed_at,
            ss.id AS state_id
        FROM profiles p

        LEFT JOIN ml_state ms
            ON ms.id = 1

        LEFT JOIN similarity_state ss
            ON ss.id = 1

        LEFT JOIN similar_profiles sp
            ON sp.profile_id = p.id
            AND sp.data_revision = ss.computed_revision

        LEFT JOIN profiles p2
            ON p2.id = sp.similar_profile_id

        WHERE p.id = CAST(? AS UNSIGNED)

        ORDER BY sp.rank_position ASC
    `;

    const [rows] = await pool.execute(sql, [profileId]);

    if (rows.length === 0) {
        return null;
    }

    const state = rows[0];

    if (state.data_revision === null || state.state_id === null) {
        throw new Error('Missing similarity state');
    }

    const computed = state.computed_revision !== null;

    const stale =
        !computed ||
        state.data_revision !== state.computed_revision;

    const results = rows
        .filter(row => row.id !== null)
        .map(row => ({
            id: row.id,
            name: row.name,
            category: row.category,
            location: row.location,
            similarity_score: Number(row.similarity_score),
            rank_position: Number(row.rank_position)
        }));

    return {
        profile_id: profileId,
        data_revision: state.data_revision,
        computed_revision: state.computed_revision,
        computed_at: state.computed_at,
        computed,
        stale,
        results
    };
}

module.exports = {
    getSimilarProfiles
};
