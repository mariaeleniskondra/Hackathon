#!/usr/bin/env python3
"""Generate synthetic Platform A data (SMEs) with controlled problems.

Platform A uses its OWN field names (the connector maps them):
  company_id, company_name, industry, expertise, offered_services,
  required_services, city, about, last_modified

About 10% of the records get exactly one deliberate problem:
  rejected by the validator : missing_name, missing_id, invalid_date
  fixed by the normalizer   : list_as_string, messy_text, unknown_term,
                              city_variant

All data is synthetic: fake company names, example.com style URLs
are built later by the connector, no real personal data.

Usage:
  python datasets/generate_data.py --count 40  --out datasets/platform_a_sample.json
  python datasets/generate_data.py --count 500 --out datasets/platform_a.json
A <out>.meta.json file records seed, counts and the expected rejections.
"""
import argparse
import json
import random
from datetime import datetime, timedelta, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
TAXONOMY = HERE / "taxonomy.json"

PROBLEM_RATE = 0.10
REJECTED_KINDS = ("missing_name", "missing_id", "invalid_date")
FIXABLE_KINDS = ("list_as_string", "messy_text", "unknown_term", "city_variant")
ALL_KINDS = REJECTED_KINDS + FIXABLE_KINDS

# Tool-like terms go to `expertise` (skills); the rest are services.
SKILL_TERMS = {"Python", "JavaScript", "React", "SQL", "Java", "Figma", "Photoshop"}

INDUSTRY_LABEL = {
    "Technology": "Technology",
    "Data": "Data & Analytics",
    "Marketing": "Marketing",
    "Design": "Design",
    "Business": "Business Services",
}
# Which domains a company in domain X typically needs help from.
NEEDS_FROM = {
    "Technology": ["Marketing", "Design", "Business"],
    "Data": ["Technology", "Business"],
    "Marketing": ["Technology", "Design", "Data"],
    "Design": ["Technology", "Marketing"],
    "Business": ["Technology", "Marketing", "Data"],
}
CITIES = ["Patras", "Athens", "Thessaloniki", "Heraklion", "Larissa", "Volos", "Ioannina"]
CITY_VARIANTS = {"Patras": "Patra", "Athens": "Athina", "Thessaloniki": "Salonica"}

PREFIX = ["Nova", "Aegean", "Helix", "Orion", "Atlas", "Delta", "Pulse", "Vertex",
          "Olympus", "Zenith", "Argo", "Pixel", "Lumen", "Meta", "Terra", "Nimbus",
          "Alpha", "Cosmos", "Kratos", "Ionian"]
SUFFIX = ["Solutions", "Labs", "Studio", "Partners", "Systems", "Works", "Group",
          "Consulting", "Digital", "Hub"]
UNKNOWN_TERMS = ["Quantum Knitting", "Drone Choreography", "Blockchain Gardening",
                 "Podcast Foley", "Hologram Tailoring"]

ABOUT = {
    "Technology": "{name} builds {s} for small businesses in {city}.",
    "Data": "{name} helps companies in {city} with {s} and decision support.",
    "Marketing": "{name} runs {s} campaigns for local brands in {city}.",
    "Design": "{name} delivers {s} for startups and shops in {city}.",
    "Business": "{name} offers {s} to growing companies in {city}.",
}


def load_terms():
    data = json.loads(TAXONOMY.read_text(encoding="utf-8"))
    by_domain = {}
    for term in data["terms"]:
        by_domain.setdefault(term["domain"], []).append(term)
    return by_domain


def pick_name(rng, used):
    for _ in range(100):
        name = f"{rng.choice(PREFIX)} {rng.choice(SUFFIX)}"
        if name not in used:
            used.add(name)
            return name
    name = f"{rng.choice(PREFIX)} {rng.choice(SUFFIX)} {len(used) + 1}"
    used.add(name)
    return name


def maybe_synonym(rng, term):
    """Sometimes write a term as one of its synonyms (realistic noise)."""
    if term["synonyms"] and rng.random() < 0.2:
        return rng.choice(term["synonyms"])
    return term["canonical"]


def make_record(rng, index, by_domain, used_names):
    domain = rng.choice(sorted(by_domain))
    terms = by_domain[domain]
    skills = [t for t in terms if t["canonical"] in SKILL_TERMS]
    services = [t for t in terms if t["canonical"] not in SKILL_TERMS]

    offered = rng.sample(services, k=min(len(services), rng.randint(1, 3)))
    expertise = (rng.sample(skills, k=min(len(skills), rng.randint(1, 3)))
                 if skills else rng.sample(offered, k=1))

    need_pool = []
    for other in NEEDS_FROM[domain]:
        need_pool += [t for t in by_domain[other] if t["canonical"] not in SKILL_TERMS]
    required = rng.sample(need_pool, k=rng.randint(1, 2))
    if rng.random() < 0.05:  # a few companies state no needs
        required = []

    name = pick_name(rng, used_names)
    city = rng.choice(CITIES)
    when = datetime(2026, 11, 26, tzinfo=timezone.utc) - timedelta(
        days=rng.randint(0, 45), hours=rng.randint(0, 23), minutes=rng.randint(0, 59))

    return {
        "company_id": f"SME{index:03d}",
        "company_name": name,
        "industry": INDUSTRY_LABEL[domain],
        "expertise": [maybe_synonym(rng, t) for t in expertise],
        "offered_services": [maybe_synonym(rng, t) for t in offered],
        "required_services": [maybe_synonym(rng, t) for t in required],
        "city": city,
        "about": ABOUT[domain].format(
            name=name, city=city,
            s=" and ".join(t["canonical"] for t in offered[:2])),
        "last_modified": when.strftime("%Y-%m-%dT%H:%M:%SZ"),
    }


def apply_problem(rng, record, kind, n):
    if kind == "missing_name":
        record["company_name"] = "" if n % 2 else None
    elif kind == "missing_id":
        record["company_id"] = "" if n % 2 else None
    elif kind == "invalid_date":
        record["last_modified"] = rng.choice(["yesterday", "31/13/2026", "not a date"])
    elif kind == "list_as_string":
        for key in ("expertise", "offered_services", "required_services"):
            record[key] = "; ".join(record[key])
    elif kind == "messy_text":
        record["company_name"] = "  " + record["company_name"].upper() + "  "
        record["about"] = "  " + record["about"].replace(" ", "   ", 2)
        record["offered_services"] = [s.upper() for s in record["offered_services"]]
    elif kind == "unknown_term":
        record["expertise"] = record["expertise"] + [rng.choice(UNKNOWN_TERMS)]
    elif kind == "city_variant":
        record["city"] = CITY_VARIANTS.get(record["city"], record["city"].lower())


def generate(count, seed):
    rng = random.Random(seed)
    by_domain = load_terms()
    used_names = set()
    records = [make_record(rng, i, by_domain, used_names) for i in range(1, count + 1)]

    n_problems = round(count * PROBLEM_RATE)
    problem_idx = rng.sample(range(count), n_problems)
    counts = {kind: 0 for kind in ALL_KINDS}
    for n, idx in enumerate(problem_idx):
        kind = ALL_KINDS[n % len(ALL_KINDS)]
        apply_problem(rng, records[idx], kind, n)
        counts[kind] += 1

    meta = {
        "seed": seed,
        "count": count,
        "problems": counts,
        "expected_rejected": sum(counts[k] for k in REJECTED_KINDS),
    }
    return records, meta


def main():
    parser = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    parser.add_argument("--count", type=int, default=500)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--out", default=str(HERE / "platform_a.json"))
    args = parser.parse_args()

    records, meta = generate(args.count, args.seed)
    out = Path(args.out)
    out.write_text(json.dumps(records, ensure_ascii=False, indent=2) + "\n",
                   encoding="utf-8")
    meta_path = out.with_suffix(".meta.json")
    meta_path.write_text(json.dumps(meta, indent=2) + "\n", encoding="utf-8")
    print(f"Wrote {out.name}: {args.count} records, "
          f"{sum(meta['problems'].values())} with problems "
          f"({meta['expected_rejected']} should be rejected)")


if __name__ == "__main__":
    main()
