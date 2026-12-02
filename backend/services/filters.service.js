// Options for the search filters (the dropdowns in the React FilterSidebar).
// Each option comes with how many profiles have it, e.g. { value: "Patras", count: 132 }.
const { pool } = require('../config/db');

const TYPES = ['SME', 'Young Entrepreneur', 'Freelancer'];

async function countBy(sql) {
  const [rows] = await pool.query(sql);
  return rows.map((row) => ({ value: row.value, count: Number(row.count) }));
}

async function getFilterOptions() {
  const typeCounts = await countBy(
    'SELECT type AS value, COUNT(*) AS count FROM profiles GROUP BY type'
  );
  // All three types are always listed, even with 0 profiles, in a fixed order.
  const types = TYPES.map((value) => ({
    value,
    count: (typeCounts.find((t) => t.value === value) || { count: 0 }).count,
  }));

  const categories = await countBy(
    `SELECT category AS value, COUNT(*) AS count FROM profiles
      WHERE category IS NOT NULL GROUP BY category ORDER BY category`
  );
  const locations = await countBy(
    `SELECT location AS value, COUNT(*) AS count FROM profiles
      WHERE location IS NOT NULL GROUP BY location ORDER BY location`
  );
  const sources = await countBy(
    `SELECT s.name AS value, COUNT(p.id) AS count FROM sources s
       LEFT JOIN profiles p ON p.source_id = s.source_id
      GROUP BY s.source_id, s.name ORDER BY s.source_id`
  );
  // Only canonical skills (from the taxonomy) that at least one profile has.
  const skills = await countBy(
    `SELECT t.name AS value, COUNT(*) AS count FROM profile_skills l
       JOIN terms t ON t.term_id = l.term_id
      WHERE t.is_canonical = 1
      GROUP BY t.term_id, t.name ORDER BY t.name`
  );

  return { types, categories, locations, sources, skills };
}

module.exports = { getFilterOptions };
