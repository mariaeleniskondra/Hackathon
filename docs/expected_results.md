# Expected results for the sample dataset

## Similar profiles (similarity)

For a profile in one of these groups, most of its Top-5 similar profiles should come from the same group.

### Software and web development

| id | name | type | source |
|---|---|---|---|
| 1 | Tech Solutions | SME | Platform A |
| 2 | Software Experts | SME | Platform A |
| 3 | CodeCraft Labs | SME | Platform A |
| 4 | Nikos Dev | Freelancer | Platform B |
| 5 | Backend Builder | Freelancer | Platform B |
| 6 | AppStart | Young Entrepreneur | Platform B |
| 7 | DataBridge | SME | Platform A |
| 8 | Cloud Maria | Freelancer | Platform B |
| 9 | ShopStack | Young Entrepreneur | Platform B |

### Digital marketing

| id | name | type | source |
|---|---|---|---|
| 10 | Marketing Studio | Freelancer | Platform B |
| 11 | Growth Agency | SME | Platform A |
| 12 | Eleni Social | Freelancer | Platform B |
| 13 | BuzzBoost | Young Entrepreneur | Platform B |
| 14 | AdVantage | SME | Platform A |
| 15 | Copy & Co | Freelancer | Platform B |
| 16 | MarketPulse | SME | Platform A |
| 17 | LocalReach | Young Entrepreneur | Platform B |

### Design, branding and photography

| id | name | type | source |
|---|---|---|---|
| 18 | Pixel Design | Freelancer | Platform B |
| 19 | Brand Factory | SME | Platform A |
| 20 | Anna Graphics | Freelancer | Platform B |
| 21 | Visionary UX | Young Entrepreneur | Platform B |
| 22 | Lens Stories | Freelancer | Platform B |
| 23 | Studio Forma | SME | Platform A |
| 24 | Motion Kostas | Freelancer | Platform B |
| 25 | PackLab | Young Entrepreneur | Platform B |

### Agriculture, food and food logistics

| id | name | type | source |
|---|---|---|---|
| 26 | Agro Farm | SME | Platform A |
| 27 | Olive Grove Co | SME | Platform A |
| 28 | Honey Hills | Young Entrepreneur | Platform B |
| 29 | Feta Dairy | SME | Platform A |
| 30 | Greek Pantry | SME | Platform A |
| 31 | Green Sprouts | Young Entrepreneur | Platform B |
| 32 | Vineyard Kalamata | SME | Platform A |
| 33 | FastFreight | SME | Platform A |

### Accounting, legal and business consulting

| id | name | type | source |
|---|---|---|---|
| 34 | Numbers Ltd | SME | Platform A |
| 35 | Sofia Accounts | Freelancer | Platform B |
| 36 | LexPartners | SME | Platform A |
| 37 | StartRight | Young Entrepreneur | Platform B |
| 38 | Taxwise | Freelancer | Platform B |
| 39 | Bizz Advisors | SME | Platform A |
| 40 | GDPR Guard | Freelancer | Platform B |
| 41 | HR Plus | SME | Platform A |

## Potential partners (matchmaking)

| needs (id, name) | offers (id, name) | term | reverse |
|---|---|---|---|
| 1 Tech Solutions | 10 Marketing Studio | Digital Marketing | Web Development |
| 11 Growth Agency | 3 CodeCraft Labs | Web Development | - |
| 2 Software Experts | 19 Brand Factory | Graphic Design | - |
| 6 AppStart | 18 Pixel Design | UX Design | Web Development |
| 18 Pixel Design | 4 Nikos Dev | Web Development | - |
| 26 Agro Farm | 9 ShopStack | E-commerce Development | - |
| 27 Olive Grove Co | 25 PackLab | Packaging Design | - |
| 29 Feta Dairy | 33 FastFreight | Logistics | - |
| 37 StartRight | 34 Numbers Ltd | Accounting | - |
| 37 StartRight | 36 LexPartners | Legal Advice | - |
| 34 Numbers Ltd | 1 Tech Solutions | Web Development | - |
| 42 Blue Sea Hotel | 22 Lens Stories | Photography | - |
| 28 Honey Hills | 19 Brand Factory | Branding | - |
| 33 FastFreight | 5 Backend Builder | Software Development | - |

## Edge cases

- Empty needs: 5 Backend Builder, 15 Copy & Co, 24 Motion Kostas, 45 Translate It, 47 XYZ
- Empty description: 46 Quiet Freelancer
- Almost empty text: 47 XYZ
