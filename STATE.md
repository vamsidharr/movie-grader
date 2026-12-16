# Movie Grader — Session State

Goal: desktop app (Rust + Slint) — search movie by name, pick from possible
matches, show ratings from IMDb, Rotten Tomatoes, Metacritic, Letterboxd.

## Verified data paths (probed Dec 15 2026, all confirmed working)

All requests need browser-like headers: User-Agent Chrome/131, Accept-Language.

### 1. IMDb suggest (search candidates)
GET https://v3.sg.media-imdb.com/suggestion/titles/x/{query}.json
JSON: {"d":[{id:"tt1375666", l:"Inception", q:"feature", qid:"movie", y:2010,
s:"actors...", i:{imageUrl,width,height}}]}
Filter qid=="movie" for candidates.

### 2. IMDb rating (GraphQL)
POST https://caching.graphql.imdb.com/
Headers REQUIRED (403 without): content-type: application/json,
accept: application/graphql+json, application/json, origin: https://www.imdb.com,
referer: https://www.imdb.com/, x-imdb-client-name: imdb-web-next,
x-imdb-user-language: en-US, x-imdb-user-country: US, User-Agent.
Body: {"query":"query($id:ID!){title(id:$id){id titleText{text} releaseYear{year} ratingsSummary{aggregateRating voteCount}}}","variables":{"id":"tt1375666"}}
Response: data.title.ratingsSummary.aggregateRating (8.8), voteCount.

### 3. RT search
GET https://www.rottentomatoes.com/search?search={query}
Rows: <search-page-media-row ...> attrs: release-year, tomatometer-score,
tomatometer-is-certified, tomatometer-sentiment, audience-score.
Title link: <a href="https://www.rottentomatoes.com/m/..." slot="title">

### 4. RT movie page scorecard
GET https://www.rottentomatoes.com/m/{slug}
Extract: id="media-scorecard-json" then content up to </script> (tag may span
lines; do NOT require <script id=... adjacency — match id attr then next >).
JSON keys: criticsScore{scorePercent:"86%", averageRating:"8.40", ratingCount,
certified, sentiment}, audienceScore{scorePercent:"91%", averageRating:"4.4",
bandedRatingCount:"250,000+ Ratings", sentiment}.

### 5. MC search
GET https://www.metacritic.com/search/{query}/
Items: <div class="search-item" ...> blocks; movie link href="/movie/{slug}/".
Non-movie items (game/tv) have no /movie/ href — skip them.

### 6. MC movie page
GET https://www.metacritic.com/movie/{slug}/
Regex: Metascore (\d+) \(([^)]+)\) based on (\d+) critic reviews
=> ('74', 'Generally favorable', '42')

### 7. LB search
GET https://letterboxd.com/s/search/films/{query}/
Items: data-item-name="Inception (2010)" data-item-slug="inception"
data-item-link="/film/inception/" (this attribute order works; alt order = 0).

### 8. LB movie page JSON-LD
GET https://letterboxd.com/film/{slug}/
<script type="application/ld+json"> content is wrapped: /* <![CDATA[ */ {...} /* ]]> */
Strip the CDATA markers, json-parse, take object with "@type":"Movie".
aggregateRating: {ratingValue:4.24, bestRating:5, reviewCount, ratingCount}.

## Architecture decisions
- Slint 1.19.1 + fluent style (match my-notes conventions), build.rs with
  CompilerConfiguration (NOT CompilerConfig).
- ureq blocking HTTP on std::thread; slint::invoke_from_event_loop for UI updates.
- Flow: search -> IMDb suggest list -> user picks -> fan out to 4 sources
  (each source's own search to resolve its movie page, match by year) ->
  fetch page -> parse score -> update detail pane.

## Status
- [x] All 8 endpoints probed + parse structures verified
- [x] Scaffold project (Cargo.toml, build.rs, ui/app.ui.slint, src/main.rs) — all files written
- [x] UI: search box, candidates list, ratings detail pane, File>Quit menu (Ctrl+Q), Help>About
- [x] Implement fetchers + parsers in src/main.rs (complete)
- [x] FIX: Send/threading compile errors — resolved (see Build notes)
- [x] cargo build debug + release — both clean, no warnings
- [x] smoke test — GUI launches cleanly under Xvfb; data paths probed live (see Network)
- [x] git init + commit (no remote configured; commit 07d996a on main)
- [x] FIX: Metacritic search→resolve always failed with "Metacritic: not found" — resolved (see Build notes)
- [x] Full pipeline verified live for Inception (2010) and Dune (2021): IMDb/RT/MC/LB all return scores

## Network verification (probed live Dec 15–16 2026, all four sources returning scores)
Confirmed against "Inception" (tt1375666) and "Dune" (2021):
- IMDb suggest + GraphQL: OK (IMDb 8.8 / ~2.9M votes).
- Rotten Tomatoes: OK. Search title links + `<search-page-media-row release-year=...>` present;
  resolved movie slug is `/m/inception` (NOT `/m/inception_2010`) and carries `media-scorecard-json`
  → criticsScore.scorePercent "86%" (certified fresh, ratingCount 364), audienceScore "91%".
- Metacritic: OK. Search page `<div class="search-item">` blocks each carry an `href="/movie/{slug}/"`;
  resolved via slugify + year guard → movie page "Metascore 74 (Generally favorable) based on 42 critic
  reviews" matches the Rust regex. Dune (2021) correctly resolves to the Villeneuve film (Metascore 74),
  not the 1984 remake's 47.
- Letterboxd movie PAGE (`/film/{slug}/`): OK. JSON-LD `aggregateRating.ratingValue 4.24, bestRating 5`.
- Letterboxd SEARCH (`/s/search/films/{query}/`): still BLOCKED by a Cloudflare JS challenge, but this no
  longer matters — `lb_resolve` no longer calls search. It derives the slug from the IMDb title via
  `slugify()` and verifies it against the movie page's JSON-LD (the /film/{slug}/ page is NOT challenged).
  Verified: "Inception"→/inception/, "The Dark Knight" (2008)→/the-dark-knight/.

Note: `ModelRc::from(Vec<T>)` does NOT exist in Slint 1.19.1; use `VecModel::from(Vec<T>)` instead
(`Vec<T>` does not impl `Model`).

## Build notes — Send/threading errors: FIXED (not a resume point)
`cargo build` previously exited 101 with ~121 E0277 "cannot be sent between threads safely".
Root cause: the strong `AppWindow` handle and `Rc`-based `candidates`/`suggest_cache` were captured
into `Send` closures (`std::thread::spawn` / `slint::invoke_from_event_loop`), but `AppWindow` holds
`Cell`/`UnsafeCell` types and `Rc` is not `Send`.

Fix applied to src/main.rs:
- Replaced `Rc<RefCell<Vec<SuggestItem>>>` with `Arc<Mutex<Vec<SuggestItem>>>` (Send). `.borrow()`
  → `.lock().unwrap()`.
- Dropped the persistent `Rc<VecModel<Candidate>>`; build a `Vec<Candidate>` on the worker thread and
  `ui.set_candidates(ModelRc::from(Rc::new(VecModel::from(cands))))` (VecModel::from(Vec) exists;
  Vec<T> does NOT impl Model, and ModelRc::from(Vec) does NOT exist).
- All UI access now goes through `slint::Weak<AppWindow>` (Weak IS Send) + `.upgrade().expect(...)`.
  The strong `ui` is captured by NEITHER the search nor the pick closure — this matters because a
  `move` closure would move `ui` and break the later `ui.run()`.
- Immediate setters in `on_pick_candidate` upgrade a Weak (not the strong handle); `set_loading(true)`
  in `on_search` runs before the thread move-captures the Weak.

Verified: `cargo build` and `cargo build --release` both succeed, no warnings. Debug binary launches
cleanly under `xvfb-run` (MESA-EGL software-render warnings are cosmetic in the virtual display).

## Session history
- First session (local-62a6b783...): probed everything, died before writing code.
- Probe artifacts: ~/.hermes/cache/scratch/probe3.py + probe/ saved HTML.
- Second session (local-7201a7bb...): wrote all project files, hit the Send errors
  above; paused here at user request. Next session: apply fix plan, build, smoke test.
- Third session (this one): applied the fix (Weak<AppWindow> + Arc<Mutex>, VecModel build on
  worker, no strong-handle capture), fixed E0277/E0382/E0505, both debug + release build clean,
  GUI launches under Xvfb. Probed all data paths live (Inception): IMDb/RT/MC/LB-page green;
  LB *search* blocked by Cloudflare JS challenge. git init still pending (no remote).
- Fourth session (this one): verified debug + release builds clean, added .gitignore (/target),
  git init + initial commit 07d996a on main. Pending: resolve LB search (Cloudflare challenge)
  or ship without it; then user live-tests the GUI.
- Fifth session (this one): found and fixed a latent Metacritic bug. The search→resolve regex used a
  lookahead `(?=...)`, which Rust's `regex` crate rejects at compile time — so `mc_resolve` always
  returned an error and the app printed "Metacritic: not found" for every movie (the previous session
  verified only MC's *movie-page* parser, never this *search* path). Rewrote `mc_resolve` to enumerate
  `<div class="search-item">` blocks via `str::split` instead of a lookahead-bounded match; removed the
  debug eprintln noise. Verified live: Inception (2010) → IMDb 8.8, RT 86%, MC 74/100, LB 4.2/5; Dune
  (2021) → MC 74 (correctly the Villeneuve film, not the 1984 remake's 47). All four sources green,
  3/3 unit tests pass, debug + release build clean, GUI launches under Xvfb. App is feature-complete;
  next step: user live-tests the GUI.