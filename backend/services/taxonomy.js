// Term normalization for the API. Uses the SAME datasets/taxonomy.json as the
// Python connectors, so a profile created by hand gets the same canonical terms
// as an imported one (e.g. "web dev" -> "Web Development").
const fs = require('fs');
const path = require('path');

const TAXONOMY_PATH = path.resolve(__dirname, '..', '..', 'datasets', 'taxonomy.json');

let termMap = null;

function loadTermMap() {
  if (termMap) return termMap;
  const data = JSON.parse(fs.readFileSync(TAXONOMY_PATH, 'utf8'));
  termMap = new Map();
  for (const term of data.terms) {
    termMap.set(term.canonical.toLowerCase(), term.canonical);
    for (const synonym of term.synonyms || []) {
      if (!termMap.has(synonym.toLowerCase())) termMap.set(synonym.toLowerCase(), term.canonical);
    }
  }
  return termMap;
}

// Trim and collapse repeated whitespace (same as clean_text in Python).
function cleanText(value) {
  if (value === undefined || value === null) return '';
  return String(value).replace(/\s+/g, ' ').trim();
}

// ["web dev", " Web Development ", "Quantum Knitting"]
//   -> [{ name: "Quantum Knitting", isCanonical: false }, { name: "Web Development", isCanonical: true }]
// De-duplicated (case-insensitive) and sorted by name, like normalize_term_list.
function normalizeTermList(values) {
  const map = loadTermMap();
  const seen = new Map();
  for (const raw of values || []) {
    const text = cleanText(raw);
    if (!text) continue;
    const canonical = map.get(text.toLowerCase());
    const term = canonical ? { name: canonical, isCanonical: true } : { name: text, isCanonical: false };
    if (!seen.has(term.name.toLowerCase())) seen.set(term.name.toLowerCase(), term);
  }
  return [...seen.values()].sort((a, b) => a.name.toLowerCase().localeCompare(b.name.toLowerCase()));
}

module.exports = { cleanText, normalizeTermList };
