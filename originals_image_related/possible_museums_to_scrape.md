# Possible Museums to Scrape

Notes on online catalogues for major ancient-pottery collections and whether they can be scraped for the Global Pot Project. BAPD and CVA are already covered elsewhere and are not re-evaluated here.

---

## 1. Staatliche Antikensammlungen, Munich

**Verdict: not worth scraping directly.** No in-house online catalogue. The only dedicated digital presence is via the Bavarian aggregator **bavarikon**, which holds a curated ~138-object subset across Antikensammlungen + Glyptothek combined — far too small to represent the pottery holdings.

- Museum site (`antike-am-koenigsplatz.mwn.de`): informational only, no searchable DB.
- **bavarikon**
  - Collection URL: `https://www.bavarikon.de/object/bav:BSB-CMS-0000000000002125?lang=en`
  - Search: `/search?collectionid=bav:BSB-CMS-0000000000002125&offset=N` (pagination in offsets of 50)
  - Object URL: `/object/bav:SAG-OBJ-<id>?lang=en`
  - Images: IIIF via `api.digitale-sammlungen.de/iiif/image/v2/<id>@<model>/full/!400,400/0/default.jpg`
  - `robots.txt`: 10 s crawl-delay, mostly permissive.
  - Licence: **CC BY-NC-ND 4.0**

Since BAPD already covers Munich's Greek pottery (records tagged `Munich, Antikensammlungen: <inv.no>`), there is no benefit to scraping bavarikon for pottery.

---

## 2. Antikensammlung, Staatliche Museen zu Berlin

**Verdict: highly scrapable.** Ceramic holdings ~19,000 objects (vases, architectural/figural terracottas, lamps). Two digital entry points; one has a proper public JSON API.

### 2a. museum-digital (SMB subdomain) — recommended
- Institution page: `https://smb.museum-digital.de/institution/10`
- Browse: `/objects` — total across all SMB is 252,034; Antikensammlung filter still to be nailed on the live UI (the `institution=10` and `institution_id=10` query parameters did not filter via WebFetch; the actual parameter name needs to be read off the live page).
- **Public JSON API**: `/export/json/?limit=N&offset=M` returns structured records, including:
  - `object_id`, `object_inventory_number`
  - `object_type`, `object_name`, `object_description`
  - `object_material_technique`, `object_dimensions`
  - `object_events` (provenance, dating, find-spot)
  - `object_images` (`folder`, `filename_loc`, `preview`)
  - `object_literature`, `object_links`
  - `licence`, `inscriptions`, `acknowledgements`
- Swagger docs: `/swagger`
- Images: `https://asset.museum-digital.org/smb/images/<folder>/<filename>`; previews exist as `200w_<filename>`.
- `robots.txt`: no crawl-delay set; admin endpoints blocked but JSON export endpoint works on direct requests. Be polite and self-rate-limit (~1 req/s).
- Each record cross-links to the canonical SMB record (`id.smb.museum/object/<id>`), enabling clean joins against SMB inventory numbers.

### 2b. SMB-digital (`recherche.smb.museum`, `smb-digital.de`)
- Official Staatliche Museen eMuseumPlus system. JavaScript SPA — plain HTTP fetch returns an empty shell. Would require a headless browser or reverse-engineering internal JSON endpoints.
- Stable object URLs: `smb-digital.de/eMuseumPlus?...&objectId=<id>` and `id.smb.museum/object/<id>`.
- Since museum-digital mirrors the same institution with a proper API, **do not bother with this one** unless a specific object isn't on museum-digital.

### Proposed workflow for Berlin
1. Visit `smb.museum-digital.de/institution/10` in a browser, read the actual filter parameter name from the URL.
2. Page through `/export/json/` with that filter, `limit=100`, increasing `offset`, until exhausted.
3. Client-side filter records where `object_type` or `object_material_technique` matches pottery-relevant terms (Vase, Amphora, Kylix, Krater, Oinochoe, Hydria, Keramik, Terrakotta…).
4. Download preview thumbnails first, then full-res images for the vetted subset.
5. Normalise into the GPP master-metadata schema (`b_` prefix for Berlin, by convention).

Expected yield: on the order of 15,000–19,000 ceramic records with at least one image each.

---

## 3. Rijksmuseum, Amsterdam

**Verdict: exemplary API — but scope is post-classical / non-Western, not ancient Mediterranean.** One of the best-designed public museum APIs anywhere: open, keyless, CC-BY metadata, public-domain images, bulk dumps. The question is whether the *collection* fits GPP, not whether we can get at it.

### Collection scope
Dutch art & history museum. Pottery holdings are strong in:
- **Delftware** (Dutch tin-glazed earthenware)
- **Chinese & Japanese export porcelain**
- **Meissen, European faience**, and other post-medieval ceramics

Effectively **no Greek / Roman / Etruscan material**. For a global-pottery project this is a plausible source for early-modern / Asian ceramics, not for antiquity.

### Total catalogue
- 800,000+ object records
- 600,000+ high-resolution images
- Metadata: **CC-BY**; most digitised images: **public domain**

### API surface (three options)
1. **Search API (recommended, modern)** — `https://data.rijksmuseum.nl/search/collection`
   - No API key required
   - 100 results/page, cursor pagination via `pageToken`
   - Linked Art JSON-LD output; resolve identifiers through related APIs for full records
   - Filters: `type`, `material`, `creator`, `title`, `description`
2. **Legacy REST API (deprecated but live, easiest for prototyping)** — `https://www.rijksmuseum.nl/api/en/collection`
   - Requires a free API key (instant, from a Rijksstudio account)
   - Flat JSON, simpler to parse
   - Parameters include `type`, `material`, `imgonly`, `ps` (page size), `p` (page number)
3. **OAI-PMH bulk harvesting** — `data.rijksmuseum.nl/docs/oai-pmh/`
4. **Bulk N-Triples dumps** — 15 dumps including an Image dump (580k files) and a Work dump (321k), downloadable via time-limited Azure links. No ceramic-specific dump; filter client-side.

### robots.txt
- `/en/collection/search?*` and `/nl/collectie/zoeken?*` blocked — these are the HTML search UI and shouldn't be scraped anyway.
- The `data.rijksmuseum.nl` API is the sanctioned route and not restricted.

### Proposed workflow
1. Prototype via the legacy API with a free key: `...?key=<KEY>&type=porcelain&imgonly=True&ps=100&p=1`, paged through until empty.
2. Full ingest via Search API + Linked Art resolves, filtering `type` to ceramic-relevant vocabulary (pottery, porcelain, earthenware, faience, stoneware, Delftware).
3. Image URLs come through as IIIF endpoints (`iiif.micr.io/...`); fetch full-res at the chosen size.
4. Expected yield: on the order of 20–30k ceramic records with images — predominantly Delftware and Asian export ware.

---

## 4. Princessehof, Leeuwarden (Nationaal Keramiekmuseum)

**Verdict: outstanding target, arguably the best so far for GPP.** 100% ceramics, globally scoped, fully accessible via a clean JSON API through the Dutch national aggregator. No API key.

### Scope
National Museum of Ceramics. Total holdings: ~35,000 objects, **all ceramic**. Coverage is global — Dutch Delftware, broader European, Chinese, Japanese, Islamic/Persian, pre-Columbian, contemporary. Direct fit for a global-pottery project.

### Platform
The museum's own portal at `collectie.princessehof.nl` is powered by **DIW (Delving Instant Web-search)** — a JavaScript front-end, awkward to scrape directly. But every record is harvested into **Collectie Nederland**, the Dutch national cultural-heritage aggregator, which exposes a fully open Delving / Europeana-style JSON API.

### API
- **Base**: `http://data.collectienederland.nl/api/search/v2/`
- **Filter**: `qf=delving_spec:princessehof` (+ `qf=delving_hasDigitalObject:true` for image-only records)
- **Pagination**: `start=N&rows=M` (standard Solr)
- **Format**: `format=json`
- **Record counts verified**:
  - **29,536 Princessehof records** total
  - **29,049 with digital images** (near-complete image coverage)
- **Schema**: Europeana Data Model (EDM) — `dc_title`, `dc_creator`, `dc_subject`, `dc_date`, `dc_description`, `dcterms_medium`, `dcterms_extent`, `nave_material_facet`, `europeana_dataProvider`, `europeana_isShownBy` (full image URL), `europeana_isShownAt` (landing page), `europeana_object`, etc.
- **Image server**: `https://tracker.tresoar.nl/PHadlibapi/wwwopac.ashx?command=getcontent&value=<INV>%20%5B01%5D.jpg&server=images` — Adlib CMS backend via Tresoar (Frisian heritage consortium).
- **Canonical museum landing page**: `https://collectie.princessehof.nl/?diw-id=tresoar_princessehof_<ID>`

### robots.txt
- `princessehof.nl/robots.txt` → 404 (default-allow).
- Self-rate-limit to ~1 req/s against the aggregator to be polite.

### Proposed workflow
1. Loop `start=0, 1000, 2000…` with `rows=1000` against `data.collectienederland.nl/api/search/v2/?qf=delving_spec:princessehof&qf=delving_hasDigitalObject:true&format=json`, until `start >= numfound`.
2. For each record, persist EDM fields, and download `europeana_isShownBy` as the image.
3. Normalise into GPP master-metadata schema (`ph_` prefix for Princessehof).
4. Expected yield: ~29,000 ceramic records with images, global provenance.

---

## 5. J. Paul Getty Museum (Getty Center + Getty Villa), Los Angeles

**Verdict: top-tier open-data target.** Fully open Linked Art / JSON-LD platform with Activity Streams feed, SPARQL endpoint, IIIF images, and Getty Vocabularies for classification joins. Among the best-documented museum data platforms anywhere.

### Scope relevant to GPP
The URL supplied (`getty.edu/art/collection/gallery/10P5XD`) is a *gallery* at the **Getty Villa**, where the **Greek, Roman, and Etruscan antiquities** are displayed. The Villa holds significant painted Greek vases, Roman terra sigillata, and South Italian pottery — strong GPP fit, though the absolute count is modest compared to Berlin or Princessehof.

- Institution total: ~127,000 works
- Open Content Program: ~86,000 public-domain images (most with CC0 / "no known copyright restrictions")

### Platform architecture
Built on the **LOD Gateway** (open-source at `github.com/thegetty/lod-gateway`).

- **Linked Art JSON-LD per object** — `https://data.getty.edu/museum/collection/object/<UUID>`
  - Example: `…/object/b5158010-6eec-4127-bed9-f9027120ae90`
  - Full CIDOC-CRM / linked.art record: production events, materials, classifications (with AAT URIs), dimensions, provenance, subject terms, IIIF manifest link.
- **Activity Streams 2.0 feed (canonical harvest path)** — `https://data.getty.edu/museum/collection/activity-stream`
  - 44,113 pages, ~4.4M activity entries (creates/updates) at time of check.
  - Page URL: `/activity-stream/page/<N>`.
  - Walk once to enumerate every object URI; re-harvest only new pages thereafter.
- **SPARQL endpoint** — `https://data.getty.edu/museum/collection/sparql` (UI at `/sparql-ui`).
  - Allows filtering by AAT classification — e.g. join to `aat:300045611` for vases, `aat:300010666` for pottery — so you can pre-select pottery-only UUIDs instead of harvesting everything.
- **Getty Vocabularies (AAT/TGN/ULAN)** — `http://vocab.getty.edu/` with full N-Triples bulk downloads.
- **Front-end URLs** — `getty.edu/art/collection/object/<SLUG>` (e.g. `10865S`). Short-code slugs differ from LOD UUIDs; resolve via SPARQL on `identified_by` if needed.

### Images
- **IIIF manifests** embedded in Linked Art records.
- **Open Content Program**: public-domain images, explicitly no-copyright-restrictions.
- Other images: downloadable subject to terms.

### robots.txt
- Default-allow for normal user agents. Only AhrefsBot and Yeti restricted; `/cgi-bin` and `/research/collections/mirador/` blocked.
- No crawl-delay set — self-rate-limit to ~1 req/s.
- The `data.getty.edu` LOD API is not restricted.

### Proposed workflow
1. **SPARQL pre-filter**: run a query against `data.getty.edu/museum/collection/sparql` selecting objects `classified_as` descending from AAT pottery/vessel — returns only pottery UUIDs.
2. **Fetch Linked Art JSON-LD** for each UUID at `…/object/<UUID>`.
3. **Fetch IIIF manifests** and download images at chosen size.
4. **Normalise via AAT IDs** into the GPP master-metadata schema (`gv_` or `gt_` prefix for Getty). AAT IDs already are the lingua franca of museum pottery cataloguing, so this gives free cross-museum joins.
5. Expected yield: low-single-digit thousands of pottery objects with high-quality metadata and mostly CC0 images — smaller than Berlin or Princessehof, but uniquely rich in antiquities and well-annotated.

---

## Summary table

| Museum | Catalogue | Scrapable? | Useful for GPP? |
|---|---|---|---|
| Munich, Antikensammlungen | bavarikon (~138 objects) | Yes, trivially | No — already in BAPD at higher resolution |
| Berlin, Antikensammlung | museum-digital.de JSON API (~19k ceramics) | Yes, via documented JSON API | **Yes** — big ancient-Mediterranean ceramic holdings, API-friendly |
| Rijksmuseum, Amsterdam | data.rijksmuseum.nl Search API + bulk dumps (~800k objects total) | **Yes, exemplary** — open API, CC-BY / public domain | Scope-dependent — Delftware & Asian porcelain, effectively no ancient Mediterranean |
| Princessehof, Leeuwarden | Collectie Nederland Delving API (~29k ceramic records with images) | **Yes, exemplary** — open JSON API, Europeana schema | **Top-tier** — 100% ceramics, globally scoped |
| Getty (Center + Villa), Los Angeles | data.getty.edu Linked Art + SPARQL + Activity Streams (~127k works, ~86k CC0 images) | **Yes, exemplary** — full Linked Art / JSON-LD, IIIF, open vocabularies | **Yes** — moderate volume, uniquely rich metadata, Villa covers Greek/Roman/Etruscan pottery |

---

## Rough yield estimate — how many pots can we actually get?

| Museum | Ceramic records with images | Scope |
|---|---:|---|
| **Princessehof** | ~29,000 | Global ceramics (Dutch, Asian, Islamic, pre-Columbian, contemporary) |
| **Berlin, Antikensammlung** | ~15,000–19,000 | Ancient Mediterranean (vases + terracottas + lamps; ~15k if you exclude lamps / architectural terracottas) |
| **Rijksmuseum** | ~20,000–30,000 | Delftware + Asian export porcelain + European faience; essentially no antiquity |
| **Getty (Villa + Center)** | ~2,000–5,000 | Greek/Roman/Etruscan at the Villa + decorative-arts ceramics at the Center |
| Munich | skip | ~100 at most via bavarikon, and already in BAPD |

### Totals under different scope assumptions
- **Ancient Mediterranean only** (Berlin + Getty-Villa, tiny slice of Princessehof): **~18,000–22,000** pots.
- **All ceramics, excluding Rijksmuseum** (Berlin + Princessehof + Getty): **~46,000–53,000** pots.
- **Everything ceramic, including Rijksmuseum**: **~65,000–85,000** pots.

### Caveats
- Berlin's 19k figure is the museum's own claim for the full ceramic collection; image-coverage fraction on museum-digital is likely 60–90% but unverified here.
- Princessehof's 29k is hard-verified via the API (`numfound = 29,049` with images).
- Rijksmuseum's pottery subset is a ballpark; the API can give an exact count in one request if we decide it's in scope.
- Getty's pottery subset requires a SPARQL classification filter to nail down precisely — the low-single-thousands estimate is directional.

### Most efficient high-value slice
**Princessehof + Berlin ≈ 45k pots** via two clean JSON APIs, covering two very different cultural windows (globally distributed post-classical + Mediterranean antiquity) with minimal overlap with anything already in GPP.

---

*Compiled 2026-04-21.*
