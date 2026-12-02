#!/usr/bin/env python3
"""Generate synthetic Platform B data (Freelancers and Young Entrepreneurs) as CSV.

Platform B uses its OWN column names (connector_b.py maps them):
  freelancer_id, full_name, profile_kind, profession, skills, services,
  products, needs, city, description, profile_url, updated_at

Lists are ONE cell separated by ";" (e.g. "python; React ;SEO").
Terms are sometimes written as synonyms, in capitals or with extra spaces.

About 10% of the rows get exactly one deliberate problem:
  rejected by the validator : missing_name, missing_id, invalid_date, unknown_kind
  fixed by the normalizer   : messy_text, unknown_term, city_variant

All data is synthetic: invented names, example.com style URLs, no real people.

Usage:
  python datasets/generate_platform_b.py --count 40  --out datasets/platform_b_sample.csv
  python datasets/generate_platform_b.py --count 500 --out datasets/platform_b.csv
A <out>.meta.json file records seed, counts and the expected rejections.
"""
import argparse
import csv
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
TAXONOMY = HERE / "taxonomy.json"
SOURCE_URL = "https://platform-b.example"

COLUMNS = ["freelancer_id", "full_name", "profile_kind", "profession", "skills",
           "services", "products", "needs", "city", "description", "profile_url",
           "updated_at"]

PROBLEM_RATE = 0.10
REJECTED_KINDS = ("missing_name", "missing_id", "invalid_date", "unknown_kind")
FIXABLE_KINDS = ("messy_text", "unknown_term", "city_variant")
ALL_KINDS = REJECTED_KINDS + FIXABLE_KINDS

SKILL_TERMS = {"Python", "JavaScript", "React", "SQL", "Java", "Figma", "Photoshop"}
PROFESSION = {
    "Technology": "Software Developer",
    "Data": "Data Analyst",
    "Marketing": "Marketing Specialist",
    "Design": "Designer",
    "Business": "Business Consultant",
}
NEEDS_FROM = {
    "Technology": ["Marketing", "Design", "Business"],
    "Data": ["Technology", "Business"],
    "Marketing": ["Technology", "Design", "Data"],
    "Design": ["Technology", "Marketing"],
    "Business": ["Technology", "Marketing", "Data"],
}
PRODUCTS = {
    "Technology": ["Mobile App", "WordPress Theme", "Browser Extension"],
    "Data": ["Analytics Dashboard Template"],
    "Marketing": ["Marketing Course", "Content Calendar Template"],
    "Design": ["Icon Pack", "Font", "Stock Photos"],
    "Business": ["Business Plan Template"],
}
CITIES = ["Patras", "Athens", "Thessaloniki", "Heraklion", "Larissa", "Volos", "Ioannina"]
CITY_VARIANTS = {"Patras": "PATRA", "Athens": "athina", "Thessaloniki": "Salonica"}

FIRST = ["Alex", "Maria", "Nikos", "Eleni", "Kostas", "Sofia", "Giorgos", "Anna",
         "Dimitris", "Katerina", "Petros", "Ioanna", "Stelios", "Christina", "Vasilis",
         "Despina", "Thanos", "Irini", "Manolis", "Lena"]
LAST = ["Demo", "Testopoulos", "Sample", "Example", "Fictional", "Placeholder",
        "Mockidis", "Synthetou", "Dummy", "Fakeas"]
STARTUP = ["Spark", "Bloom", "Kite", "Nest", "Loop", "Wave", "Seed", "Flux", "Beam", "Root"]
STARTUP_SUFFIX = ["Lab", "Works", "Studio", "Hub", "Co"]
UNKNOWN_TERMS = ["Quantum Knitting", "Drone Choreography", "Blockchain Gardening",
                 "Podcast Foley", "Hologram Tailoring"]

DESCRIPTION = {
    "Freelancer": "Freelance {p} based in {city}, offering {s}.",
    "Young Entrepreneur": "Young startup from {city} working on {s}.",
}


def load_terms():
    data = json.loads(TAXONOMY.read_text(encoding="utf-8"))
    by_domain = {}
    for term in data["terms"]:
        by_domain.setdefault(term["domain"], []).append(term)
    return by_domain


def unique_name(rng, used, kind):
    for attempt in range(200):
        if kind == "Freelancer":
            name = f"{rng.choice(FIRST)} {rng.choice(LAST)}"
        else:
            name = f"{rng.choice(STARTUP)} {rng.choice(STARTUP_SUFFIX)}"
        if attempt > 100:
            name = f"{name} {len(used) + 1}"
        if name not in used:
            used.add(name)
            return name
    raise RuntimeError("could not build a unique name")


def write_term(rng, term):
    """Canonical, synonym, or messy casing: realistic noise for the normalizer."""
    text = term["canonical"]
    if term["synonyms"] and rng.random() < 0.25:
        text = rng.choice(term["synonyms"])
    roll = rng.random()
    if roll < 0.10:
        text = text.upper()
    elif roll < 0.20:
        text = text.lower()
    return text


def join_cell(rng, items):
    """Join with ';' and sometimes uneven spaces, e.g. 'SEO ;python;  React'."""
    seps = ["; ", ";", " ; ", ";  "]
    out = ""
    for i, item in enumerate(items):
        out += item if i == 0 else rng.choice(seps) + item
    return out


def make_row(rng, index, by_domain, used_names):
    kind = "Freelancer" if rng.random() < 0.65 else "Young Entrepreneur"
    domain = rng.choice(sorted(by_domain))
    terms = by_domain[domain]
    skill_pool = [t for t in terms if t["canonical"] in SKILL_TERMS]
    service_pool = [t for t in terms if t["canonical"] not in SKILL_TERMS]

    services = rng.sample(service_pool, k=min(len(service_pool), rng.randint(1, 2)))
    skills = (rng.sample(skill_pool, k=min(len(skill_pool), rng.randint(1, 3)))
              if skill_pool else rng.sample(service_pool, k=1))

    need_pool = []
    for other in NEEDS_FROM[domain]:
        need_pool += [t for t in by_domain[other] if t["canonical"] not in SKILL_TERMS]
    needs = rng.sample(need_pool, k=rng.randint(1, 2))
    if rng.random() < 0.08:
        needs = []

    products = []
    if kind == "Young Entrepreneur" or rng.random() < 0.15:
        products = rng.sample(PRODUCTS[domain], k=1)

    prefix = "FR" if kind == "Freelancer" else "YE"
    ext_id = f"{prefix}{index:03d}"
    name = unique_name(rng, used_names, kind)
    city = rng.choice(CITIES)
    when = datetime(2026, 11, 26, tzinfo=timezone.utc) - timedelta(
        days=rng.randint(0, 45), hours=rng.randint(0, 23), minutes=rng.randint(0, 59))

    description = DESCRIPTION[kind].format(
        p=PROFESSION[domain].lower(), city=city,
        s=" and ".join(t["canonical"].lower() for t in services))
    if rng.random() < 0.03:
        description = ""  # some profiles have no description at all

    return {
        "freelancer_id": ext_id,
        "full_name": name,
        "profile_kind": kind if rng.random() < 0.7 else kind.lower(),
        "profession": PROFESSION[domain],
        "skills": join_cell(rng, [write_term(rng, t) for t in skills]),
        "services": join_cell(rng, [write_term(rng, t) for t in services]),
        "products": join_cell(rng, products),
        "needs": join_cell(rng, [write_term(rng, t) for t in needs]),
        "city": city,
        "description": description,
        # Some rows have no URL: the connector then builds one from the id.
        "profile_url": f"{SOURCE_URL}/u/{ext_id}" if rng.random() < 0.8 else "",
        "updated_at": when.strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


def apply_problem(rng, row, kind, n):
    if kind == "missing_name":
        row["full_name"] = "" if n % 2 else "   "
    elif kind == "missing_id":
        row["freelancer_id"] = ""
    elif kind == "invalid_date":
        row["updated_at"] = rng.choice(["yesterday", "31/13/2026", "not a date"])
    elif kind == "unknown_kind":
        row["profile_kind"] = rng.choice(["robot", "corporation", ""])
    elif kind == "messy_text":
        row["full_name"] = "  " + row["full_name"].upper() + "  "
        row["description"] = "  " + row["description"].replace(" ", "   ", 2)
        row["skills"] = row["skills"].upper()
    elif kind == "unknown_term":
        row["skills"] = join_cell(rng, [row["skills"], rng.choice(UNKNOWN_TERMS)])
    elif kind == "city_variant":
        row["city"] = CITY_VARIANTS.get(row["city"], row["city"].lower())


def generate(count, seed):
    rng = random.Random(seed)
    by_domain = load_terms()
    used_names = set()
    rows = [make_row(rng, i, by_domain, used_names) for i in range(1, count + 1)]

    n_problems = round(count * PROBLEM_RATE)
    problem_idx = rng.sample(range(count), n_problems)
    counts = {kind: 0 for kind in ALL_KINDS}
    for n, idx in enumerate(problem_idx):
        kind = ALL_KINDS[n % len(ALL_KINDS)]
        apply_problem(rng, rows[idx], kind, n)
        counts[kind] += 1

    meta = {
        "seed": seed,
        "count": count,
        "problems": counts,
        "expected_rejected": sum(counts[k] for k in REJECTED_KINDS),
    }
    return rows, meta


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--count", type=int, default=500)
    parser.add_argument("--seed", type=int, default=7)
    parser.add_argument("--out", default=str(HERE / "platform_b.csv"))
    args = parser.parse_args()

    rows, meta = generate(args.count, args.seed)
    out = Path(args.out)
    with out.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=COLUMNS)
        writer.writeheader()
        writer.writerows(rows)
    meta_path = out.with_suffix(".meta.json")
    meta_path.write_text(json.dumps(meta, indent=2) + "\n", encoding="utf-8")
    print(f"Wrote {out.name}: {args.count} rows, "
          f"{sum(meta['problems'].values())} with problems "
          f"({meta['expected_rejected']} should be rejected)")


if __name__ == "__main__":
    main()