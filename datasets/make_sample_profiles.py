"""
Builds datasets/sample_profiles.json (50 profiles) and docs/expected_results.md.
Run from the repo root:  python datasets/make_sample_profiles.py
"""
import json
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
UPDATED_AT = "2026-11-26T10:00:00Z"

SOURCES = {
    "A": (1, "Platform A", "https://platform-a.example"),
    "B": (2, "Platform B", "https://platform-b.example"),
}

P = []

def add(group, src, typ, name, category, location, description, skills, services, products, needs):
    P.append(dict(group=group, src=src, type=typ, name=name, category=category, location=location,
                  description=description, skills=skills, services=services, products=products, needs=needs))

SME, YE, FR = "SME", "Young Entrepreneur", "Freelancer"

# --- Group 1: software / web development
add("web", "A", SME, "Tech Solutions", "Technology", "Patras",
    "Software development company building web applications and APIs for small businesses",
    ["Python", "React", "SQL"], ["Web Development", "Software Development"], [], ["Digital Marketing"])
add("web", "A", SME, "Software Experts", "Technology", "Athens",
    "Custom software development and web application solutions for retail and logistics",
    ["Python", "JavaScript", "React"], ["Web Development", "Software Development"], [], ["Graphic Design"])
add("web", "A", SME, "CodeCraft Labs", "Technology", "Thessaloniki",
    "Web development studio delivering e-commerce sites and custom web applications",
    ["JavaScript", "Node.js", "React"], ["Web Development", "E-commerce Development"], [], ["Accounting"])
add("web", "B", FR, "Nikos Dev", "Technology", "Patras",
    "Freelance full-stack web developer working with React and Node.js",
    ["React", "Node.js", "JavaScript"], ["Web Development"], [], ["Digital Marketing"])
add("web", "B", FR, "Backend Builder", "Technology", "Athens",
    "Freelance backend developer for REST APIs, databases and cloud deployment",
    ["Python", "SQL", "Cloud Computing"], ["Software Development", "Cloud Consulting"], [], [])
add("web", "B", YE, "AppStart", "Technology", "Heraklion",
    "Young startup building mobile and web applications for local businesses",
    ["Mobile Development", "React", "JavaScript"], ["Mobile App Development", "Web Development"], [],
    ["UX Design", "Legal Advice"])
add("web", "A", SME, "DataBridge", "Technology", "Thessaloniki",
    "Software company specializing in data engineering, SQL databases and analytics dashboards",
    ["Python", "SQL", "Data Analysis"], ["Data Analytics", "Software Development"], [], ["Digital Marketing"])
add("web", "B", FR, "Cloud Maria", "Technology", "Patras",
    "Freelance cloud engineer setting up hosting, cloud infrastructure and web deployments",
    ["Cloud Computing", "Linux", "Python"], ["Cloud Consulting"], [], ["Accounting"])
add("web", "B", YE, "ShopStack", "Technology", "Ioannina",
    "Young team building e-commerce web shops for small producers",
    ["JavaScript", "React", "E-commerce"], ["E-commerce Development", "Web Development"], [],
    ["Photography", "Digital Marketing"])

# --- Group 2: digital marketing
add("marketing", "B", FR, "Marketing Studio", "Marketing", "Patras",
    "Digital marketing and online advertising services for small businesses",
    ["SEO", "Advertising"], ["Digital Marketing"], [], ["Web Development"])
add("marketing", "A", SME, "Growth Agency", "Marketing", "Athens",
    "Digital marketing agency running social media campaigns, SEO and online advertising",
    ["SEO", "Social Media", "Advertising"], ["Digital Marketing", "Social Media Management"], [],
    ["Web Development", "Graphic Design"])
add("marketing", "B", FR, "Eleni Social", "Marketing", "Thessaloniki",
    "Freelance social media manager creating content and campaigns for brands",
    ["Social Media", "Copywriting"], ["Social Media Management", "Content Writing"], [], ["Graphic Design"])
add("marketing", "B", YE, "BuzzBoost", "Marketing", "Athens",
    "Young marketing startup offering SEO, digital marketing and influencer campaigns",
    ["SEO", "Social Media"], ["Digital Marketing"], [], ["Data Analytics"])
add("marketing", "A", SME, "AdVantage", "Marketing", "Patras",
    "Advertising agency for online advertising, branding campaigns and digital marketing",
    ["Advertising", "Branding"], ["Digital Marketing", "Branding"], [], ["Photography"])
add("marketing", "B", FR, "Copy & Co", "Marketing", "Heraklion",
    "Freelance copywriter writing website content, blogs and marketing copy",
    ["Copywriting", "SEO"], ["Content Writing"], [], [])
add("marketing", "A", SME, "MarketPulse", "Marketing", "Thessaloniki",
    "Market research and digital marketing analytics for consumer brands",
    ["Data Analysis", "SEO"], ["Market Research", "Digital Marketing"], [], ["Software Development"])
add("marketing", "B", YE, "LocalReach", "Marketing", "Ioannina",
    "Young entrepreneur helping local shops with social media and digital marketing",
    ["Social Media", "Advertising"], ["Social Media Management", "Digital Marketing"], [], ["Web Development"])

# --- Group 3: design
add("design", "B", FR, "Pixel Design", "Design", "Athens",
    "Freelance UX and UI designer for web and mobile applications",
    ["UX Design", "UI Design", "Figma"], ["UX Design"], [], ["Web Development"])
add("design", "A", SME, "Brand Factory", "Design", "Thessaloniki",
    "Design studio for branding, logo design and graphic design",
    ["Graphic Design", "Branding", "Illustration"], ["Graphic Design", "Branding"], [], ["Digital Marketing"])
add("design", "B", FR, "Anna Graphics", "Design", "Patras",
    "Freelance graphic designer creating logos, packaging and print materials",
    ["Graphic Design", "Illustration"], ["Graphic Design", "Packaging Design"], [], ["Photography"])
add("design", "B", YE, "Visionary UX", "Design", "Athens",
    "Young design startup offering UX research and UI design for startups",
    ["UX Design", "UI Design", "User Research"], ["UX Design"], [], ["Software Development"])
add("design", "B", FR, "Lens Stories", "Design", "Heraklion",
    "Freelance photographer for product photography and brand visuals",
    ["Photography", "Photo Editing"], ["Photography"], [], ["Digital Marketing"])
add("design", "A", SME, "Studio Forma", "Design", "Patras",
    "Graphic design and branding agency for packaging design and visual identity",
    ["Graphic Design", "Branding"], ["Graphic Design", "Branding", "Packaging Design"], [], ["Web Development"])
add("design", "B", FR, "Motion Kostas", "Design", "Ioannina",
    "Freelance motion designer making animations and video for brands",
    ["Video Editing", "Animation"], ["Video Production"], [], [])
add("design", "B", YE, "PackLab", "Design", "Thessaloniki",
    "Young entrepreneur designing sustainable packaging for food producers",
    ["Packaging Design", "Graphic Design"], ["Packaging Design"], [], ["E-commerce Development"])

# --- Group 4: agri-food
add("agrifood", "A", SME, "Agro Farm", "Agriculture", "Patras",
    "Organic farm producing olive oil and fresh vegetables",
    ["Organic Farming"], [], ["Olive Oil", "Vegetables"], ["E-commerce Development", "Packaging Design"])
add("agrifood", "A", SME, "Olive Grove Co", "Agriculture", "Heraklion",
    "Family olive oil producer exporting organic extra virgin olive oil",
    ["Organic Farming", "Export"], [], ["Olive Oil"], ["Digital Marketing", "Packaging Design"])
add("agrifood", "B", YE, "Honey Hills", "Agriculture", "Ioannina",
    "Young beekeeper producing organic honey and bee products",
    ["Beekeeping", "Organic Farming"], [], ["Honey"], ["Branding", "E-commerce Development"])
add("agrifood", "A", SME, "Feta Dairy", "Food", "Ioannina",
    "Dairy producer of traditional feta cheese and yogurt",
    ["Food Production", "Quality Control"], [], ["Cheese", "Yogurt"], ["Logistics", "Digital Marketing"])
add("agrifood", "A", SME, "Greek Pantry", "Food", "Athens",
    "Food company packaging and selling traditional Greek products, olive oil and honey",
    ["Food Production", "Export"], ["Food Distribution"], ["Olive Oil", "Honey"], ["Photography", "Web Development"])
add("agrifood", "B", YE, "Green Sprouts", "Agriculture", "Patras",
    "Young entrepreneur growing microgreens and organic vegetables with hydroponics",
    ["Hydroponics", "Organic Farming"], [], ["Vegetables"], ["Logistics"])
add("agrifood", "A", SME, "Vineyard Kalamata", "Agriculture", "Kalamata",
    "Winery and vineyard producing organic wine and olive oil",
    ["Wine Making", "Organic Farming"], [], ["Wine", "Olive Oil"], ["Branding", "Digital Marketing"])
add("agrifood", "A", SME, "FastFreight", "Logistics", "Thessaloniki",
    "Logistics company offering refrigerated transport and food distribution",
    ["Supply Chain", "Transport"], ["Logistics", "Food Distribution"], [], ["Software Development"])

# --- Group 5: finance / legal / business services
add("business", "A", SME, "Numbers Ltd", "Finance", "Athens",
    "Accounting firm offering bookkeeping, tax returns and payroll for small businesses",
    ["Accounting", "Taxation"], ["Accounting", "Tax Consulting"], [], ["Web Development"])
add("business", "B", FR, "Sofia Accounts", "Finance", "Patras",
    "Freelance accountant handling bookkeeping and tax for freelancers",
    ["Accounting", "Taxation"], ["Accounting", "Tax Consulting"], [], ["Digital Marketing"])
add("business", "A", SME, "LexPartners", "Legal", "Thessaloniki",
    "Law firm providing legal advice on contracts, GDPR and company formation",
    ["Contract Law", "GDPR"], ["Legal Advice"], [], ["Web Development"])
add("business", "B", YE, "StartRight", "Consulting", "Athens",
    "Young consultant helping startups with business plans, funding and company formation",
    ["Business Planning", "Fundraising"], ["Business Consulting"], [], ["Accounting", "Legal Advice"])
add("business", "B", FR, "Taxwise", "Finance", "Heraklion",
    "Freelance tax advisor for small businesses and young entrepreneurs",
    ["Taxation", "Accounting"], ["Tax Consulting"], [], ["Graphic Design"])
add("business", "A", SME, "Bizz Advisors", "Consulting", "Patras",
    "Business consulting firm for strategy, funding applications and business planning",
    ["Business Planning", "Fundraising"], ["Business Consulting"], [], ["Data Analytics"])
add("business", "B", FR, "GDPR Guard", "Legal", "Athens",
    "Freelance legal advisor on GDPR compliance and data protection",
    ["GDPR", "Contract Law"], ["Legal Advice"], [], ["Software Development"])
add("business", "A", SME, "HR Plus", "Consulting", "Ioannina",
    "Human resources consulting, recruitment and payroll services",
    ["Recruitment", "Payroll"], ["HR Consulting"], [], ["Accounting"])

# --- Unrelated / edge cases
add("other", "A", SME, "Blue Sea Hotel", "Tourism", "Heraklion",
    "Boutique hotel by the sea offering rooms and guided tours",
    ["Hospitality"], ["Accommodation", "Tours"], [], ["Web Development", "Photography"])
add("other", "B", YE, "Island Tours", "Tourism", "Kalamata",
    "Young entrepreneur organizing guided tours and travel experiences",
    ["Tour Guiding", "Hospitality"], ["Tours"], [], ["Digital Marketing"])
add("other", "A", SME, "EcoBuild", "Construction", "Athens",
    "Construction company for energy efficient renovations and solar installations",
    ["Renewable Energy", "Construction"], ["Renovation", "Solar Installation"], [], ["Legal Advice"])
add("other", "B", FR, "Translate It", "Language Services", "Thessaloniki",
    "Freelance translator for English, German and Greek business documents",
    ["Translation", "Proofreading"], ["Translation"], [], [])
add("other", "B", FR, "Quiet Freelancer", "Technology", "Patras",
    "", ["Python"], [], [], ["Web Development"])
add("other", "A", SME, "XYZ", "Other", "Athens",
    "Shop", [], [], [], [])
add("other", "B", YE, "Fit Life", "Health", "Patras",
    "Young entrepreneur running personal training and nutrition coaching",
    ["Fitness", "Nutrition"], ["Personal Training"], [], ["Web Development", "Social Media Management"])
add("other", "B", FR, "Event Spark", "Events", "Kalamata",
    "Freelance event planner organizing conferences, weddings and corporate events",
    ["Event Planning"], ["Event Management"], [], ["Photography", "Graphic Design"])
add("other", "A", SME, "Print House", "Printing", "Ioannina",
    "Printing company for packaging, labels and marketing materials",
    ["Printing"], ["Printing"], [], ["Graphic Design"])

assert len(P) == 50, len(P)

counters = {"A": 0, "B": 0}
prefix = {SME: "SME", YE: "YE", FR: "FR"}
profiles = []
for i, p in enumerate(P, start=1):
    counters[p["src"]] += 1
    source_id, source, source_url = SOURCES[p["src"]]
    ext = f"{prefix[p['type']]}{counters[p['src']]:03d}"
    profiles.append({
        "id": i, "external_id": ext, "name": p["name"], "type": p["type"],
        "description": p["description"], "category": p["category"], "location": p["location"],
        "skills": p["skills"], "services": p["services"], "products": p["products"], "needs": p["needs"],
        "source_id": source_id, "source": source, "source_url": source_url,
        "profile_url": f"{source_url}/profile/{ext}", "updated_at": UPDATED_AT,
    })

by_name = {p["name"]: p for p in profiles}

PAIRS = [
    ("Tech Solutions", "Marketing Studio", "Digital Marketing"),
    ("Growth Agency", "CodeCraft Labs", "Web Development"),
    ("Software Experts", "Brand Factory", "Graphic Design"),
    ("AppStart", "Pixel Design", "UX Design"),
    ("Pixel Design", "Nikos Dev", "Web Development"),
    ("Agro Farm", "ShopStack", "E-commerce Development"),
    ("Olive Grove Co", "PackLab", "Packaging Design"),
    ("Feta Dairy", "FastFreight", "Logistics"),
    ("StartRight", "Numbers Ltd", "Accounting"),
    ("StartRight", "LexPartners", "Legal Advice"),
    ("Numbers Ltd", "Tech Solutions", "Web Development"),
    ("Blue Sea Hotel", "Lens Stories", "Photography"),
    ("Honey Hills", "Brand Factory", "Branding"),
    ("FastFreight", "Backend Builder", "Software Development"),
]
pair_rows = []
for needer, offerer, term in PAIRS:
    a, b = by_name[needer], by_name[offerer]
    reverse = sorted(set(b["needs"]) & set(a["services"] + a["skills"]))
    pair_rows.append((a, b, term, reverse))

out = ROOT / "datasets" / "sample_profiles.json"
out.write_text(json.dumps(profiles, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")

groups = {}
for p, raw in zip(profiles, P):
    groups.setdefault(raw["group"], []).append(p)

titles = {
    "web": "Software and web development",
    "marketing": "Digital marketing",
    "design": "Design, branding and photography",
    "agrifood": "Agriculture, food and food logistics",
    "business": "Accounting, legal and business consulting",
}

lines = ["# Expected results for the sample dataset", "",
         "## Similar profiles (similarity)", "",
         "For a profile in one of these groups, most of its Top-5 similar profiles should come from the same group.", ""]
for key, title in titles.items():
    lines += [f"### {title}", "", "| id | name | type | source |", "|---|---|---|---|"]
    for p in groups[key]:
        lines.append(f"| {p['id']} | {p['name']} | {p['type']} | {p['source']} |")
    lines.append("")

lines += ["## Potential partners (matchmaking)", "",
          "| needs (id, name) | offers (id, name) | term | reverse |", "|---|---|---|---|"]
for a, b, term, reverse in pair_rows:
    lines.append(f"| {a['id']} {a['name']} | {b['id']} {b['name']} | {term} | {', '.join(reverse) or '-'} |")

edge = [p for p in profiles if not p["needs"]]
lines += ["", "## Edge cases", "",
          "- Empty needs: " + ", ".join(f"{p['id']} {p['name']}" for p in edge),
          f"- Empty description: {by_name['Quiet Freelancer']['id']} Quiet Freelancer",
          f"- Almost empty text: {by_name['XYZ']['id']} XYZ", ""]
doc = ROOT / "docs" / "expected_results.md"
doc.parent.mkdir(exist_ok=True)
doc.write_text("\n".join(lines), encoding="utf-8")

print(f"Wrote {len(profiles)} profiles to {out.relative_to(ROOT)} and {doc.relative_to(ROOT)}")

