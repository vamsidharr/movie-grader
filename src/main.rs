use slint::{ComponentHandle, ModelRc, SharedString, VecModel};
use std::collections::{HashMap, VecDeque, hash_map::DefaultHasher};
use std::hash::{Hash, Hasher};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, OnceLock};
use std::time::Duration;

slint::include_modules!();

const UA: &str = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36";
const MAX_TEXT_RESPONSE: u64 = 8 * 1024 * 1024;
const MAX_IMAGE_RESPONSE: u64 = 12 * 1024 * 1024;
const SEARCH_CACHE_LIMIT: usize = 30;
const PERSON_CACHE_LIMIT: usize = 100;
const TOPIC_CACHE_LIMIT: usize = 40;
const HISTORY_LIMIT: usize = 30;

static HTTP_AGENT: OnceLock<ureq::Agent> = OnceLock::new();
static WORKER_SLOTS: OnceLock<WorkerSlots> = OnceLock::new();
static ATTR_RE: OnceLock<regex::Regex> = OnceLock::new();
static RT_ROW_RE: OnceLock<regex::Regex> = OnceLock::new();
static RT_MOVIE_LINK_RE: OnceLock<regex::Regex> = OnceLock::new();
static RT_TV_LINK_RE: OnceLock<regex::Regex> = OnceLock::new();
static MC_MOVIE_HREF_RE: OnceLock<regex::Regex> = OnceLock::new();
static MC_TV_HREF_RE: OnceLock<regex::Regex> = OnceLock::new();
static MC_SCORE_RE: OnceLock<regex::Regex> = OnceLock::new();
static HTML_TITLE_RE: OnceLock<regex::Regex> = OnceLock::new();
static HTML_YEAR_RE: OnceLock<regex::Regex> = OnceLock::new();
static JSONLD_RE: OnceLock<regex::Regex> = OnceLock::new();
static CACHE_WRITE_COUNTER: AtomicU64 = AtomicU64::new(0);
static TMDB_CREDENTIAL_CACHE: OnceLock<Mutex<Option<String>>> = OnceLock::new();

struct WorkerSlots {
    available: Mutex<usize>,
    released: Condvar,
}

struct WorkerPermit<'a> {
    slots: &'a WorkerSlots,
}

impl WorkerSlots {
    fn new(limit: usize) -> Self {
        Self {
            available: Mutex::new(limit),
            released: Condvar::new(),
        }
    }

    fn acquire(&self) -> WorkerPermit<'_> {
        let mut available = self.available.lock().unwrap_or_else(|e| e.into_inner());
        while *available == 0 {
            available = self
                .released
                .wait(available)
                .unwrap_or_else(|e| e.into_inner());
        }
        *available -= 1;
        WorkerPermit { slots: self }
    }
}

impl Drop for WorkerPermit<'_> {
    fn drop(&mut self) {
        let mut available = self
            .slots
            .available
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *available += 1;
        self.slots.released.notify_one();
    }
}

fn acquire_worker_slot() -> WorkerPermit<'static> {
    WORKER_SLOTS.get_or_init(|| WorkerSlots::new(4)).acquire()
}

fn agent() -> ureq::Agent {
    HTTP_AGENT
        .get_or_init(|| {
            ureq::AgentBuilder::new()
                .timeout(Duration::from_secs(25))
                .user_agent(UA)
                .build()
        })
        .clone()
}

fn read_bounded(reader: impl Read, limit: u64, kind: &str) -> Result<Vec<u8>, String> {
    let mut bytes = Vec::new();
    reader
        .take(limit + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| format!("Could not read {kind} response: {e}"))?;
    if bytes.len() as u64 > limit {
        return Err(format!("{kind} response exceeded {limit} bytes"));
    }
    Ok(bytes)
}

fn read_text_response(response: ureq::Response) -> Result<String, String> {
    let bytes = read_bounded(response.into_reader(), MAX_TEXT_RESPONSE, "HTTP")?;
    String::from_utf8(bytes).map_err(|e| format!("HTTP response was not UTF-8: {e}"))
}

fn get(url: &str) -> Result<String, String> {
    let resp = agent()
        .get(url)
        .set("Accept-Language", "en-US,en;q=0.9")
        .set(
            "Accept",
            "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        )
        .call()
        .map_err(|e| e.to_string())?;
    read_text_response(resp)
}

struct BoundedCache<K, V> {
    limit: usize,
    values: HashMap<K, V>,
    access_order: VecDeque<K>,
}

impl<K, V> BoundedCache<K, V>
where
    K: Clone + Eq + std::hash::Hash,
    V: Clone,
{
    fn new(limit: usize) -> Self {
        Self {
            limit,
            values: HashMap::new(),
            access_order: VecDeque::new(),
        }
    }

    fn insert(&mut self, key: K, value: V) {
        if self.limit == 0 {
            self.clear();
            return;
        }
        self.mark_recent(&key);
        self.values.insert(key, value);
        while self.values.len() > self.limit {
            if let Some(oldest) = self.access_order.pop_front() {
                self.values.remove(&oldest);
            } else {
                break;
            }
        }
    }

    fn get_cloned(&mut self, key: &K) -> Option<V> {
        let value = self.values.get(key).cloned()?;
        self.mark_recent(key);
        Some(value)
    }

    fn clear(&mut self) {
        self.values.clear();
        self.access_order.clear();
    }

    fn mark_recent(&mut self, key: &K) {
        if let Some(position) = self.access_order.iter().position(|item| item == key) {
            self.access_order.remove(position);
        }
        self.access_order.push_back(key.clone());
    }
}

fn write_cache_atomically(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let file_name = path.file_name().unwrap_or_default().to_string_lossy();
    let sequence = CACHE_WRITE_COUNTER.fetch_add(1, Ordering::Relaxed);
    let temp_path = parent.join(format!(
        ".{file_name}.tmp-{}-{sequence}",
        std::process::id()
    ));
    let result = (|| {
        let mut file = std::fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&temp_path)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        match std::fs::rename(&temp_path, path) {
            Ok(()) => Ok(()),
            Err(_error) if path.exists() => Ok(()),
            Err(error) => Err(error),
        }
    })();
    if result.is_err() {
        let _ = std::fs::remove_file(&temp_path);
    }
    result
}

fn request_is_current(generation: &AtomicU64, expected: u64) -> bool {
    generation.load(Ordering::SeqCst) == expected
}

fn push_bounded<T>(items: &mut Vec<T>, item: T, limit: usize) {
    items.push(item);
    if items.len() > limit {
        let remove = items.len() - limit;
        items.drain(..remove);
    }
}

fn redact_secret(message: &str, secret: &str) -> String {
    if secret.is_empty() {
        message.to_string()
    } else {
        message.replace(secret, "[REDACTED]")
    }
}

// ---------- IMDb ----------

#[derive(Clone)]
struct SuggestItem {
    id: String,
    title: String,
    year: String,
    actors: String,
    // "movie", "tvSeries" or "tvMiniSeries". Drives which source URL patterns
    // to use so a TV query never resolves to an unrelated movie.
    media_type: String,
}

fn imdb_suggest(query: &str) -> Result<Vec<SuggestItem>, String> {
    let url = format!(
        "https://v3.sg.media-imdb.com/suggestion/titles/x/{}.json",
        urlencoding(query)
    );
    let body = get(&url)?;
    let v: serde_json::Value =
        serde_json::from_str(&body).map_err(|e| format!("IMDb suggest parse: {e}"))?;
    let mut out = Vec::new();
    for item in v["d"].as_array().map(|a| a.as_slice()).unwrap_or(&[]) {
        // Include TV series (and mini-series) alongside movies. IMDb suggest
        // returns both kinds with the same shape; the qid field distinguishes
        // them. Only feature films + TV series are surfaced.
        let qid = item["qid"].as_str().unwrap_or("");
        if !matches!(qid, "movie" | "tvSeries" | "tvMiniSeries") {
            continue;
        }
        out.push(SuggestItem {
            id: item["id"].as_str().unwrap_or("").to_string(),
            title: item["l"].as_str().unwrap_or("").to_string(),
            year: item["y"]
                .as_i64()
                .map(|y| y.to_string())
                .unwrap_or_default(),
            actors: item["s"].as_str().unwrap_or("").to_string(),
            media_type: qid.to_string(),
        });
    }
    Ok(out)
}

fn urlencoding(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            b' ' => out.push_str("%20"),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

// ---------- TMDB (Person source) ----------
//
// IMDb cannot serve people: its suggest endpoint returns titles only, the
// working GraphQL endpoint has no person field, and its name/search pages are
// bot-blocked. TMDB is the only source that returns actors AND directors with
// full filmographies, so Person search is served by TMDB. TMDB needs a free
// API key (https://www.themoviedb.org/settings/api). The app prefers the
// TMDB_API_KEY environment variable and otherwise loads the credential from
// the user's platform keyring.

const TMDB_KEYRING_SERVICE: &str = "movie-grader";
const TMDB_KEYRING_USER: &str = "tmdb-api-key";

fn tmdb_keyring_entry() -> Result<keyring::Entry, String> {
    keyring::Entry::new(TMDB_KEYRING_SERVICE, TMDB_KEYRING_USER)
        .map_err(|e| format!("Could not access the system keyring: {e}"))
}

fn tmdb_credential_cache() -> &'static Mutex<Option<String>> {
    TMDB_CREDENTIAL_CACHE.get_or_init(|| Mutex::new(None))
}

fn invalidate_tmdb_credential_cache() {
    *tmdb_credential_cache().lock().unwrap() = None;
}

fn tmdb_api_key() -> Result<String, String> {
    if let Ok(key) = std::env::var("TMDB_API_KEY") {
        let key = key.trim();
        if !key.is_empty() {
            return Ok(key.to_string());
        }
    }

    if let Some(key) = tmdb_credential_cache().lock().unwrap().clone() {
        return Ok(key);
    }

    let key = tmdb_keyring_entry()?.get_password().map_err(|e| match e {
        keyring::Error::NoEntry => {
            "TMDB credential not configured — use Help > TMDB settings".to_string()
        }
        _ => format!("Could not read TMDB credential from the system keyring: {e}"),
    })?;
    *tmdb_credential_cache().lock().unwrap() = Some(key.clone());
    Ok(key)
}

fn save_tmdb_api_key(key: &str) -> Result<(), String> {
    let key = key.trim();
    if key.is_empty() {
        return Err("TMDB credential cannot be empty".to_string());
    }
    tmdb_keyring_entry()?
        .set_password(key)
        .map_err(|e| format!("Could not save TMDB credential to the system keyring: {e}"))?;
    invalidate_tmdb_credential_cache();
    Ok(())
}

fn clear_tmdb_api_key() -> Result<(), String> {
    let result = match tmdb_keyring_entry()?.delete_credential() {
        Ok(()) => Ok(()),
        Err(keyring::Error::NoEntry) => Ok(()),
        Err(e) => Err(format!(
            "Could not remove TMDB credential from the system keyring: {e}"
        )),
    };
    if result.is_ok() {
        invalidate_tmdb_credential_cache();
    }
    result
}

// TMDB accepts a v3 API key as a query parameter or a v4 read-access token as
// a bearer token. Support both so a single TMDB_API_KEY variable works with
// either credential supplied by the user.
fn tmdb_get(url: &str) -> Result<String, String> {
    let key = tmdb_api_key()?;
    let (request_url, bearer) = if key.starts_with("eyJ") {
        (url.to_string(), true)
    } else {
        let separator = if url.contains('?') { '&' } else { '?' };
        (
            format!("{url}{separator}api_key={}", urlencoding(&key)),
            false,
        )
    };

    let mut req = agent().get(&request_url).set("Accept", "application/json");
    if bearer {
        req = req.set("Authorization", &format!("Bearer {key}"));
    }
    let response = req.call().map_err(|e| {
        let message = redact_secret(&e.to_string(), &key);
        redact_secret(&message, &urlencoding(&key))
    })?;
    read_text_response(response).map_err(|e| {
        let message = redact_secret(&e, &key);
        redact_secret(&message, &urlencoding(&key))
    })
}

fn tmdb_watch_region() -> String {
    std::env::var("TMDB_WATCH_REGION")
        .ok()
        .map(|value| value.trim().to_uppercase())
        .filter(|value| value.len() == 2)
        .unwrap_or_else(|| "US".to_string())
}

// Download gallery images to the app's OS cache directory. Slint decodes the
// local files on the UI thread, while network I/O remains on the worker thread.
fn download_gallery(urls: &[String], cancellation: Option<(&AtomicU64, u64)>) -> Vec<PathBuf> {
    let Some(cache_dir) = dirs::cache_dir() else {
        return Vec::new();
    };
    let cache_dir = cache_dir.join("movie-grader").join("images");
    if std::fs::create_dir_all(&cache_dir).is_err() {
        return Vec::new();
    }

    std::thread::scope(|scope| {
        let jobs: Vec<_> = urls
            .iter()
            .take(6)
            .map(|url| {
                scope.spawn(|| {
                    if cancellation.is_some_and(|(generation, expected)| {
                        !request_is_current(generation, expected)
                    }) {
                        return None;
                    }
                    let mut hasher = DefaultHasher::new();
                    url.hash(&mut hasher);
                    let path = cache_dir.join(format!("{:016x}.jpg", hasher.finish()));
                    if !path.exists() {
                        let response = agent().get(url).call().ok()?;
                        let content_type = response.header("content-type").unwrap_or_default();
                        if !content_type.starts_with("image/") {
                            return None;
                        }
                        let bytes =
                            read_bounded(response.into_reader(), MAX_IMAGE_RESPONSE, "image")
                                .ok()?;
                        if cancellation.is_some_and(|(generation, expected)| {
                            !request_is_current(generation, expected)
                        }) {
                            return None;
                        }
                        if bytes.is_empty() {
                            return None;
                        }
                        write_cache_atomically(&path, &bytes).ok()?;
                    }
                    Some(path)
                })
            })
            .collect();
        jobs.into_iter()
            .filter_map(|job| job.join().ok().flatten())
            .collect()
    })
}

// Parse the {results} array of a TMDB /search/person response into
// SuggestItem rows carrying media_type="person" (so they flow through the
// existing candidate-building path). Pure: unit-tested below.
fn parse_tmdb_persons(body: &str) -> Result<Vec<SuggestItem>, String> {
    let v: serde_json::Value =
        serde_json::from_str(body).map_err(|e| format!("TMDB search parse: {e}"))?;
    let mut out = Vec::new();
    for r in v["results"].as_array().cloned().unwrap_or_default() {
        out.push(SuggestItem {
            id: r["id"].as_i64().unwrap_or(0).to_string(),
            title: r["name"].as_str().unwrap_or("").to_string(),
            year: String::new(),
            actors: r["known_for_department"].as_str().unwrap_or("").to_string(),
            media_type: "person".to_string(),
        });
    }
    Ok(out)
}

// Person search: key-gated. Returns a list of actors/directors matching query.
fn tmdb_person_search(query: &str) -> Result<Vec<SuggestItem>, String> {
    let url = format!(
        "https://api.themoviedb.org/3/search/person?query={}&include_adult=false",
        urlencoding(query)
    );
    let body = tmdb_get(&url)?;
    parse_tmdb_persons(&body)
}

// A single filmography entry: an acting role or a directed title.
#[derive(Clone)]
struct FilmEntry {
    title: String,
    year: String,
    role: String,
    rating: f64,
    tmdb_id: String,
    media_type: String,
}

// The parsed filmography of a TMDB person: acting cast + directed titles.
#[derive(Clone)]
struct PersonFilmography {
    name: String,
    department: String,
    biography: String,
    cast: Vec<FilmEntry>,
    directed: Vec<FilmEntry>,
    images: Vec<String>,
}

// Extract the 4-digit year from a movie release_date or TV first_air_date.
fn film_year(c: &serde_json::Value) -> String {
    let date = c["release_date"]
        .as_str()
        .or_else(|| c["first_air_date"].as_str());
    date.and_then(|d| d.split('-').next())
        .unwrap_or("")
        .to_string()
}

// Parse a TMDB /person/{id}?append_to_response=credits payload.
// Returns (name, department, acting roles, directed titles). Pure: unit-tested.
fn parse_tmdb_credits(
    body: &str,
) -> Result<(String, String, Vec<FilmEntry>, Vec<FilmEntry>), String> {
    let v: serde_json::Value =
        serde_json::from_str(body).map_err(|e| format!("TMDB credits parse: {e}"))?;
    let name = v["name"].as_str().unwrap_or("").to_string();
    let department = v["known_for_department"].as_str().unwrap_or("").to_string();

    let credits = if v["combined_credits"].is_object() {
        &v["combined_credits"]
    } else {
        &v["credits"]
    };

    let mut cast = Vec::new();
    for c in credits["cast"].as_array().cloned().unwrap_or_default() {
        cast.push(FilmEntry {
            title: c["title"]
                .as_str()
                .or_else(|| c["name"].as_str())
                .unwrap_or("")
                .to_string(),
            year: film_year(&c),
            role: c["character"].as_str().unwrap_or("").to_string(),
            rating: c["vote_average"].as_f64().unwrap_or(0.0),
            tmdb_id: c["id"].as_i64().unwrap_or(0).to_string(),
            media_type: c["media_type"].as_str().unwrap_or("movie").to_string(),
        });
    }

    let mut directed = Vec::new();
    for c in credits["crew"].as_array().cloned().unwrap_or_default() {
        if c["job"].as_str() == Some("Director") {
            directed.push(FilmEntry {
                title: c["title"]
                    .as_str()
                    .or_else(|| c["name"].as_str())
                    .unwrap_or("")
                    .to_string(),
                year: film_year(&c),
                role: "Directed".to_string(),
                rating: c["vote_average"].as_f64().unwrap_or(0.0),
                tmdb_id: c["id"].as_i64().unwrap_or(0).to_string(),
                media_type: c["media_type"].as_str().unwrap_or("movie").to_string(),
            });
        }
    }

    Ok((name, department, cast, directed))
}

// Fetch a person's filmography from TMDB (key-gated).
fn tmdb_person_filmography(tmdb_id: &str) -> Result<PersonFilmography, String> {
    let url = format!(
        "https://api.themoviedb.org/3/person/{tmdb_id}?append_to_response=combined_credits,images"
    );
    let body = tmdb_get(&url)?;
    let v: serde_json::Value =
        serde_json::from_str(&body).map_err(|e| format!("TMDB person parse: {e}"))?;
    let images = v["images"]["profiles"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|image| image["file_path"].as_str())
        .take(6)
        .map(|path| format!("https://image.tmdb.org/t/p/w500{path}"))
        .collect();
    let (name, department, cast, directed) = parse_tmdb_credits(&body)?;
    Ok(PersonFilmography {
        name,
        department,
        biography: v["biography"].as_str().unwrap_or("").to_string(),
        cast,
        directed,
        images,
    })
}

// Format a filmography as multi-line debug/test text.
fn format_filmography(p: &PersonFilmography) -> String {
    let mut out = format!("{} — {}\n\n", p.name, p.department);
    for e in &p.cast {
        out.push_str(&format!(
            "{} ({}) as {} — {:.1}\n",
            e.title, e.year, e.role, e.rating
        ));
    }
    if !p.directed.is_empty() {
        out.push_str("\nDirecting:\n");
        for e in &p.directed {
            out.push_str(&format!(
                "{} ({}) — {} — {:.1}\n",
                e.title, e.year, e.role, e.rating
            ));
        }
    }
    out.trim().to_string()
}

// Restrict IMDb suggest results to the selected search mode.
fn filter_by_mode(items: &[SuggestItem], mode: &str) -> Vec<SuggestItem> {
    match mode {
        "movie" => items
            .iter()
            .filter(|i| i.media_type == "movie")
            .cloned()
            .collect(),
        "tv" => items
            .iter()
            .filter(|i| i.media_type == "tvSeries" || i.media_type == "tvMiniSeries")
            .cloned()
            .collect(),
        // Unknown mode: return everything (fall through).
        _ => items.to_vec(),
    }
}

fn imdb_top_list_query(popular: bool) -> &'static str {
    if popular {
        r#"query($first:Int!,$types:[String!],$genres:[String!],$minVotes:Int!){advancedTitleSearch(first:$first,constraints:{titleTypeConstraint:{anyTitleTypeIds:$types},userRatingsConstraint:{ratingsCountRange:{min:$minVotes}},genreConstraint:{anyGenreIds:$genres}},sort:{sortBy:POPULARITY,sortOrder:ASC}){edges{node{title{id titleText{text} releaseYear{year} ratingsSummary{aggregateRating voteCount} titleType{id}}}}}}"#
    } else {
        r#"query($first:Int!,$types:[String!],$genres:[String!],$minVotes:Int!){advancedTitleSearch(first:$first,constraints:{titleTypeConstraint:{anyTitleTypeIds:$types},userRatingsConstraint:{aggregateRatingRange:{min:6},ratingsCountRange:{min:$minVotes}},genreConstraint:{anyGenreIds:$genres}},sort:{sortBy:USER_RATING,sortOrder:DESC}){edges{node{title{id titleText{text} releaseYear{year} ratingsSummary{aggregateRating voteCount} titleType{id}}}}}}"#
    }
}

fn imdb_top_list(media_type: &str, genre: &str) -> Result<Vec<SuggestItem>, String> {
    let types = if media_type == "tv" {
        vec!["tvSeries", "tvMiniSeries"]
    } else {
        vec!["movie"]
    };
    let genres = if genre.trim().is_empty() || genre.eq_ignore_ascii_case("Popular") {
        Vec::<&str>::new()
    } else {
        vec![genre]
    };
    let min_votes = if media_type == "tv" { 5_000 } else { 25_000 };
    let query = imdb_top_list_query(genre.eq_ignore_ascii_case("Popular"));
    let payload = serde_json::json!({
        "query": query,
        "variables": { "first": 100, "types": types, "genres": genres, "minVotes": min_votes }
    });
    let resp = agent()
        .post("https://caching.graphql.imdb.com/")
        .set("content-type", "application/json")
        .set("accept", "application/graphql+json, application/json")
        .set("origin", "https://www.imdb.com")
        .set("referer", "https://www.imdb.com/")
        .set("x-imdb-client-name", "imdb-web-next")
        .set("x-imdb-user-language", "en-US")
        .set("x-imdb-user-country", "US")
        .send_json(&payload)
        .map_err(|e| e.to_string())?;
    let body = read_text_response(resp)?;
    let v: serde_json::Value =
        serde_json::from_str(&body).map_err(|e| format!("IMDb top-list parse: {e}"))?;
    let mut items = Vec::new();
    for (rank, edge) in v["data"]["advancedTitleSearch"]["edges"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
    {
        let title = &edge["node"]["title"];
        let Some(id) = title["id"].as_str() else {
            continue;
        };
        let name = title["titleText"]["text"].as_str().unwrap_or("");
        if name.is_empty() {
            continue;
        }
        let rating = title["ratingsSummary"]["aggregateRating"]
            .as_f64()
            .unwrap_or(0.0);
        let votes = title["ratingsSummary"]["voteCount"].as_i64().unwrap_or(0);
        items.push(SuggestItem {
            id: id.to_string(),
            title: name.to_string(),
            year: title["releaseYear"]["year"]
                .as_i64()
                .map(|y| y.to_string())
                .unwrap_or_default(),
            actors: format!(
                "#{} · IMDb {:.1} · {} votes",
                rank + 1,
                rating,
                fmt_votes(votes)
            ),
            media_type: title["titleType"]["id"]
                .as_str()
                .unwrap_or(if media_type == "tv" {
                    "tvSeries"
                } else {
                    "movie"
                })
                .to_string(),
        });
    }
    if items.is_empty() {
        return Err("IMDb returned no top-list entries".to_string());
    }
    Ok(items)
}

fn imdb_rating(tt_id: &str) -> Result<(f64, i64), String> {
    let query = r#"query($id:ID!){title(id:$id){id titleText{text} releaseYear{year} ratingsSummary{aggregateRating voteCount}}}"#;
    let payload = serde_json::json!({
        "query": query,
        "variables": { "id": tt_id }
    });
    let resp = agent()
        .post("https://caching.graphql.imdb.com/")
        .set("content-type", "application/json")
        .set("accept", "application/graphql+json, application/json")
        .set("origin", "https://www.imdb.com")
        .set("referer", "https://www.imdb.com/")
        .set("x-imdb-client-name", "imdb-web-next")
        .set("x-imdb-user-language", "en-US")
        .set("x-imdb-user-country", "US")
        .send_json(&payload)
        .map_err(|e| e.to_string())?;
    let body = read_text_response(resp)?;
    let v: serde_json::Value =
        serde_json::from_str(&body).map_err(|e| format!("IMDb GraphQL parse: {e}"))?;
    let rating = v["data"]["title"]["ratingsSummary"]["aggregateRating"]
        .as_f64()
        .ok_or("no IMDb rating")?;
    let votes = v["data"]["title"]["ratingsSummary"]["voteCount"]
        .as_i64()
        .unwrap_or(0);
    Ok((rating, votes))
}

// ---------- Rotten Tomatoes ----------

fn rt_resolve(query: &str, year: &str, media_type: &str) -> Result<Option<String>, String> {
    let url = format!(
        "https://www.rottentomatoes.com/search?search={}",
        urlencoding(query)
    );
    let body = get(&url)?;
    // TV shows live at /tvs/, movies at /m/. Only match the relevant path so a
    // TV query never resolves to an unrelated movie (and vice versa).
    let link_re = if media_type == "tvSeries" || media_type == "tvMiniSeries" {
        RT_TV_LINK_RE.get_or_init(|| {
            regex::Regex::new(
                r#"<a href="(https://www\.rottentomatoes\.com/tvs/[^"]+)"[^>]*slot="title""#,
            )
            .expect("valid RT TV link regex")
        })
    } else {
        RT_MOVIE_LINK_RE.get_or_init(|| {
            regex::Regex::new(
                r#"<a href="(https://www\.rottentomatoes\.com/m/[^"]+)"[^>]*slot="title""#,
            )
            .expect("valid RT movie link regex")
        })
    };
    let links: Vec<String> = link_re
        .captures_iter(&body)
        .filter_map(|c| c.get(1).map(|m| m.as_str().to_string()))
        .collect();
    if links.is_empty() {
        return Ok(None);
    }
    // Row attributes in order (release-year, tomatometer-score)
    let row_re = RT_ROW_RE.get_or_init(|| {
        regex::Regex::new(r#"<search-page-media-row([^>]*)>"#).expect("valid RT row regex")
    });
    let rows: Vec<String> = row_re
        .captures_iter(&body)
        .filter_map(|c| c.get(1).map(|m| m.as_str().to_string()))
        .collect();

    // Pair by index; prefer a row whose release-year matches
    let attr_year = |attrs: &str| -> String {
        for (k, v) in re_attrs(attrs) {
            if k == "release-year" {
                return v;
            }
        }
        String::new()
    };
    if !year.is_empty() {
        for (attrs, link) in rows.iter().zip(&links) {
            if attr_year(attrs) == year {
                return Ok(Some(link.clone()));
            }
        }
    }
    Ok(links.first().cloned())
}

fn re_attrs(attrs: &str) -> Vec<(String, String)> {
    let re = ATTR_RE.get_or_init(|| {
        regex::Regex::new(r#"([a-z-]+)="([^"]*)""#).expect("valid attribute regex")
    });
    re.captures_iter(attrs)
        .filter_map(|c| {
            Some((
                c.get(1)?.as_str().to_string(),
                c.get(2)?.as_str().to_string(),
            ))
        })
        .collect()
}

struct RtScores {
    tomatometer: String,
    certified: bool,
    audience: String,
    critic_count: i64,
}

fn rt_scores(page_url: &str) -> Result<RtScores, String> {
    let body = get(page_url)?;
    // The scorecard JSON follows id="media-scorecard-json"; tag may span lines
    let idx = body
        .find("id=\"media-scorecard-json\"")
        .ok_or("no RT scorecard")?;
    let start = body[idx..]
        .find('>')
        .map(|p| idx + p + 1)
        .ok_or("no RT scorecard end")?;
    let end = body[start..]
        .find("</script>")
        .ok_or("no RT scorecard close")?
        + start;
    let v: serde_json::Value =
        serde_json::from_str(&body[start..end]).map_err(|e| format!("RT JSON parse: {e}"))?;
    let critics = &v["criticsScore"];
    let audience = &v["audienceScore"];
    Ok(RtScores {
        tomatometer: critics["scorePercent"].as_str().unwrap_or("").to_string(),
        certified: critics["certified"].as_bool().unwrap_or(false),
        audience: audience["scorePercent"].as_str().unwrap_or("").to_string(),
        critic_count: critics["ratingCount"].as_i64().unwrap_or(0),
    })
}

// ---------- Metacritic ----------

// Which Metacritic URL prefix to match for a given IMDb media type. TV shows
// (series/mini-series) live under /tv/, everything else under /movie/. Keeping
// this in one place stops a TV query from resolving to an unrelated movie.
fn media_slug_path(media_type: &str) -> &'static str {
    if media_type == "tvSeries" || media_type == "tvMiniSeries" {
        "/tv/"
    } else {
        "/movie/"
    }
}

fn mc_resolve(query: &str, year: &str, media_type: &str) -> Result<Option<String>, String> {
    let url = format!("https://www.metacritic.com/search/{}/", urlencoding(query));
    let body = get(&url)?;
    // Search results are <div class="search-item"> blocks, each containing a
    // movie link `href="/movie/{slug}/"`. TV shows instead use `/tv/{slug}/`.
    // Rust's regex crate doesn't support lookaround, so enumerate blocks by
    // splitting on the opening tag (each fragment is the content of one search
    // item) rather than a lookahead bounded match.
    let slug_path = media_slug_path(media_type);
    let href_re = if slug_path == "/tv/" {
        MC_TV_HREF_RE.get_or_init(|| {
            regex::Regex::new(r#"href="(/tv/[^"]+)""#).expect("valid MC TV href regex")
        })
    } else {
        MC_MOVIE_HREF_RE.get_or_init(|| {
            regex::Regex::new(r#"href="(/movie/[^"]+)""#).expect("valid MC movie href regex")
        })
    };
    const SEARCH_ITEM_OPEN: &str = "<div class=\"search-item\"";
    for block in body.split(SEARCH_ITEM_OPEN).skip(1) {
        let Some(m) = href_re.captures(block) else {
            continue; // not the relevant media type (movies have no /tv/ href)
        };
        let slug = m.get(1).unwrap().as_str();
        let year_ok = year.is_empty() || block.contains(year);
        if year_ok {
            return Ok(Some(format!("https://www.metacritic.com{slug}")));
        }
    }
    // Fallback: first matching link regardless of year.
    if let Some(m) = href_re.captures(&body) {
        return Ok(Some(format!(
            "https://www.metacritic.com{}",
            m.get(1).unwrap().as_str()
        )));
    }
    Ok(None)
}

struct McScores {
    metascore: String,
    quality: String,
    review_count: i64,
}

fn mc_scores(page_url: &str) -> Result<McScores, String> {
    let body = get(page_url)?;
    let re = MC_SCORE_RE.get_or_init(|| {
        regex::Regex::new(r"Metascore (\d+) \(([^)]+)\) based on (\d+) critic reviews")
            .expect("valid Metacritic score regex")
    });
    let caps = re
        .captures(&body)
        .ok_or_else(|| "no Metascore found".to_string())?;
    Ok(McScores {
        metascore: caps[1].to_string(),
        quality: caps[2].to_string(),
        review_count: caps[3].parse().unwrap_or(0),
    })
}

// ---------- Letterboxd ----------
//
// Letterboxd's search page (/s/search/films/...) and homepage sit behind a
// Cloudflare JS challenge that a plain ureq client cannot pass (403 +
// "Just a moment..."), while individual /film/{slug}/ pages are NOT challenged.
// So instead of searching, we derive the slug from the IMDb title and VERIFY it
// against the movie page: the JSON-LD Movie name must token-match the IMDb
// title, and the year in the <title> tag must match (this disambiguates
// remakes, e.g. /film/dune/ is the 1984 Lynch film, /film/dune-2021/ the
// Villeneuve one). Slug rules learned by probing:
//   - accents folded (Amélie -> amelie), apostrophes dropped (Don't -> dont,
//     Schindler's -> schindlers), everything else non-alphanumeric -> '-'
//   - full subtitle kept (spider-man-no-way-home, the-lord-of-the-rings-...)
//   - "&" -> '-' (fast-furious); newer duplicates use a "-{year}" suffix.

fn slugify(title: &str) -> String {
    let folded = deunicode::deunicode(title).to_lowercase();
    let mut out = String::new();
    let mut prev_hyphen = true; // suppress a leading hyphen
    for ch in folded.chars() {
        if ch.is_ascii_alphanumeric() {
            out.push(ch);
            prev_hyphen = false;
        } else if ch == '-' {
            if !prev_hyphen {
                out.push('-');
                prev_hyphen = true;
            }
        } else if matches!(ch, '\'' | '\u{2019}' | '`' | '\u{00B4}' | '\u{02BC}') {
            // Apostrophes/quotes are dropped WITHOUT inserting a hyphen.
        } else {
            if !prev_hyphen {
                out.push('-');
                prev_hyphen = true;
            }
        }
    }
    while out.ends_with('-') {
        out.pop();
    }
    out
}

fn norm_tokens(s: &str) -> Vec<String> {
    let folded = deunicode::deunicode(s).to_lowercase();
    folded
        .split(|c: char| !c.is_alphanumeric())
        .filter(|t| !t.is_empty())
        .map(|t| t.to_string())
        .collect()
}

// Lenient name match: equal token sets, OR one is a subset of the other.
// The subset case covers IMDb/LB naming drift, e.g. IMDb "Star Wars: Episode
// VIII - The Last Jedi" vs LB "Star Wars: The Last Jedi". The year check in
// lb_resolve is what keeps subsets from accepting the wrong remake.
fn names_match(imdb: &str, lb: &str) -> bool {
    let a = norm_tokens(imdb);
    let b = norm_tokens(lb);
    if a == b {
        return true;
    }
    if a.is_empty() || b.is_empty() {
        return false;
    }
    let is_subset = |small: &[String], big: &[String]| small.iter().all(|t| big.contains(t));
    is_subset(&b, &a) || is_subset(&a, &b)
}

// Release year from the page <title>: "Inception (2010) directed by ..."
fn page_year(body: &str) -> Option<String> {
    let title_re = HTML_TITLE_RE
        .get_or_init(|| regex::Regex::new(r"(?s)<title>(.*?)</title>").expect("valid title regex"));
    let title = title_re.captures(body)?.get(1)?.as_str();
    let year_re =
        HTML_YEAR_RE.get_or_init(|| regex::Regex::new(r"\((\d{4})\)").expect("valid year regex"));
    year_re
        .captures(title)?
        .get(1)
        .map(|m| m.as_str().to_string())
}

// Extract the first JSON-LD object with @type == "Movie" from a page.
fn jsonld_movie(body: &str) -> Option<serde_json::Value> {
    let re = JSONLD_RE.get_or_init(|| {
        regex::Regex::new(r#"(?s)<script type="application/ld\+json">(.*?)</script>"#)
            .expect("valid JSON-LD regex")
    });
    for caps in re.captures_iter(body) {
        let cleaned = caps[1]
            .replace("/* <![CDATA[ */", "")
            .replace("/* ]]> */", "");
        let raw = cleaned.trim();
        if raw.is_empty() {
            continue;
        }
        let Ok(v) = serde_json::from_str::<serde_json::Value>(raw) else {
            continue;
        };
        let candidates: Vec<&serde_json::Value> = if v.is_array() {
            v.as_array().unwrap().iter().collect()
        } else {
            vec![&v]
        };
        for obj in candidates {
            if obj["@type"].as_str() == Some("Movie") {
                return Some(obj.clone());
            }
        }
    }
    None
}

struct ResolvedPage {
    url: String,
    body: String,
    movie: serde_json::Value,
}

fn lb_resolve(query: &str, year: &str) -> Result<Option<ResolvedPage>, String> {
    // Candidate slugs, most-likely first.
    let base = slugify(query);
    let mut variants: Vec<String> = Vec::new();
    if !base.is_empty() {
        variants.push(base.clone());
        if !year.is_empty() {
            variants.push(format!("{base}-{year}"));
        }
        let and_slug = slugify(&query.replace('&', "and"));
        if !and_slug.is_empty() && and_slug != base {
            variants.push(and_slug);
        }
    }

    for slug in variants {
        let url = format!("https://letterboxd.com/film/{}/", slug);
        // 404 (wrong slug) or network error -> try the next variant.
        let Ok(body) = get(&url) else { continue };
        let Some(movie) = jsonld_movie(&body) else {
            continue;
        };
        let name = movie["name"].as_str().unwrap_or("");
        if !names_match(query, name) {
            continue;
        }
        // Year guard: reject a same-name remake when we know the year.
        if !year.is_empty() && page_year(&body).is_some_and(|py| py != year) {
            continue;
        }
        return Ok(Some(ResolvedPage { url, body, movie }));
    }
    Ok(None)
}

struct LbScores {
    rating: f64,
    best: f64,
    rating_count: i64,
}

fn lb_scores_from_movie(movie: &serde_json::Value) -> LbScores {
    let ar = &movie["aggregateRating"];
    LbScores {
        rating: ar["ratingValue"].as_f64().unwrap_or(0.0),
        best: ar["bestRating"].as_f64().unwrap_or(5.0),
        rating_count: ar["ratingCount"].as_i64().unwrap_or(0),
    }
}

fn lb_scores(body: &str) -> Result<LbScores, String> {
    let movie = jsonld_movie(body).ok_or("no Letterboxd Movie JSON-LD")?;
    Ok(lb_scores_from_movie(&movie))
}

// One backend credit row: a director or an actor, as parsed from Letterboxd.
// `character` is populated only when it can be resolved from an enriched
// source; Letterboxd JSON-LD gives names only, so it stays empty here.
#[derive(Clone)]
struct CreditEntry {
    name: String,
    character: String,
    tmdb_id: String,
}

// Director + main cast from an already-fetched Letterboxd page body.
// The schema.org `director`/`actor` fields are arrays of Person objects with a
// `name`; `actor` is ordered by billing, so the first entries are the main cast.
fn lb_credits_from_movie(movie: &serde_json::Value) -> (Vec<CreditEntry>, Vec<CreditEntry>) {
    (
        lb_person_list(&movie["director"]),
        lb_person_list(&movie["actor"])
            .into_iter()
            .take(8)
            .collect(),
    )
}

// Turn a schema.org Person array into backend credit rows. Names only (no
// character) — that is all Letterboxd's JSON-LD exposes.
fn lb_person_list(v: &serde_json::Value) -> Vec<CreditEntry> {
    let Some(arr) = v.as_array() else {
        return Vec::new();
    };
    arr.iter()
        .filter_map(|p| {
            p["name"].as_str().map(|s| CreditEntry {
                name: s.to_string(),
                character: String::new(),
                tmdb_id: String::new(),
            })
        })
        .collect()
}

fn ui_credit(entry: CreditEntry) -> CreditPerson {
    CreditPerson {
        name: SharedString::from(entry.name),
        character: SharedString::from(entry.character),
        tmdb_id: SharedString::from(entry.tmdb_id),
    }
}

fn ui_filmography(person: &PersonFilmography) -> Vec<FilmographyItem> {
    let mut films: Vec<(&FilmEntry, &str)> = person
        .cast
        .iter()
        .map(|film| (film, "Acting"))
        .chain(person.directed.iter().map(|film| (film, "Directed")))
        .collect();
    films.sort_by(|(a, _), (b, _)| {
        let a_year = a.year.parse::<i32>().unwrap_or(0);
        let b_year = b.year.parse::<i32>().unwrap_or(0);
        b_year.cmp(&a_year).then_with(|| b.title.cmp(&a.title))
    });

    films
        .into_iter()
        .map(|(film, role)| FilmographyItem {
            title: SharedString::from(format!("{} ({})", film.title, film.year)),
            detail: SharedString::from(if role == "Acting" && !film.role.is_empty() {
                format!("{} · Acting · {:.1}", film.role, film.rating)
            } else {
                format!("{role} · {:.1}", film.rating)
            }),
            tmdb_id: SharedString::from(film.tmdb_id.clone()),
            media_type: SharedString::from(film.media_type.clone()),
        })
        .collect()
}

fn ui_gallery(paths: Vec<PathBuf>, caption: &str) -> Vec<GalleryImage> {
    paths
        .into_iter()
        .filter_map(|path| {
            let source = slint::Image::load_from_path(Path::new(&path)).ok()?;
            Some(GalleryImage {
                source,
                caption: SharedString::from(caption),
            })
        })
        .collect()
}

fn parse_tmdb_title_credits_value(
    v: &serde_json::Value,
) -> Result<(Vec<CreditEntry>, Vec<CreditEntry>), String> {
    let directors = v["crew"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|person| person["job"].as_str() == Some("Director"))
        .filter_map(|person| {
            Some(CreditEntry {
                name: person["name"].as_str()?.to_string(),
                character: String::new(),
                tmdb_id: person["id"].as_i64()?.to_string(),
            })
        })
        .collect();
    let cast = v["cast"]
        .as_array()
        .into_iter()
        .flatten()
        .take(8)
        .filter_map(|person| {
            Some(CreditEntry {
                name: person["name"].as_str()?.to_string(),
                character: person["character"].as_str().unwrap_or("").to_string(),
                tmdb_id: person["id"].as_i64()?.to_string(),
            })
        })
        .collect();
    Ok((directors, cast))
}

#[cfg(test)]
fn parse_tmdb_title_credits(body: &str) -> Result<(Vec<CreditEntry>, Vec<CreditEntry>), String> {
    let v: serde_json::Value =
        serde_json::from_str(body).map_err(|e| format!("TMDB title credits parse: {e}"))?;
    parse_tmdb_title_credits_value(&v)
}

fn parse_tmdb_title_images_value(v: &serde_json::Value) -> Vec<String> {
    v["backdrops"]
        .as_array()
        .into_iter()
        .flatten()
        .chain(v["posters"].as_array().into_iter().flatten())
        .filter_map(|image| image["file_path"].as_str())
        .take(6)
        .map(|path| format!("https://image.tmdb.org/t/p/w780{path}"))
        .collect()
}
#[cfg(test)]
fn parse_tmdb_title_images(body: &str) -> Vec<String> {
    let Ok(v) = serde_json::from_str::<serde_json::Value>(body) else {
        return Vec::new();
    };
    parse_tmdb_title_images_value(&v)
}

fn parse_tmdb_watch_providers_value(v: &serde_json::Value, region: &str) -> String {
    let providers = &v["results"][region];
    if providers.is_null() {
        return format!("No streaming availability listed for {region}.");
    }

    let provider_names = |bucket: &str| -> Vec<String> {
        let mut names = Vec::new();
        for entry in providers[bucket].as_array().into_iter().flatten() {
            let Some(name) = entry["provider_name"].as_str() else {
                continue;
            };
            if !names.iter().any(|existing| existing == name) {
                names.push(name.to_string());
            }
        }
        names
    };

    let flatrate = provider_names("flatrate");
    let rent = provider_names("rent");
    let buy = provider_names("buy");

    let mut parts = Vec::new();
    if !flatrate.is_empty() {
        parts.push(format!("Stream: {}", flatrate.join(", ")));
    }
    if !rent.is_empty() {
        parts.push(format!("Rent: {}", rent.join(", ")));
    }
    if !buy.is_empty() {
        parts.push(format!("Buy: {}", buy.join(", ")));
    }
    if parts.is_empty() {
        return format!("No streaming availability listed for {region}.");
    }
    format!("{region} • {}", parts.join("  |  "))
}

fn tmdb_credit_topic(tmdb_id: &str, media_type: &str) -> Result<SuggestItem, String> {
    let normalized_type = if media_type == "tv" { "tv" } else { "movie" };
    let url = format!(
        "https://api.themoviedb.org/3/{normalized_type}/{tmdb_id}?append_to_response=external_ids"
    );
    let body = tmdb_get(&url)?;
    let v: serde_json::Value =
        serde_json::from_str(&body).map_err(|e| format!("TMDB title detail parse: {e}"))?;
    let imdb_id = v["external_ids"]["imdb_id"]
        .as_str()
        .filter(|id| !id.is_empty())
        .ok_or("TMDB title has no IMDb id")?;
    let title = if normalized_type == "tv" {
        v["name"].as_str()
    } else {
        v["title"].as_str()
    }
    .unwrap_or("")
    .to_string();
    let year = if normalized_type == "tv" {
        film_year(&v)
    } else {
        v["release_date"]
            .as_str()
            .and_then(|date| date.split('-').next())
            .unwrap_or("")
            .to_string()
    };
    Ok(SuggestItem {
        id: imdb_id.to_string(),
        title,
        year,
        actors: String::new(),
        media_type: if normalized_type == "tv" {
            "tvSeries".to_string()
        } else {
            "movie".to_string()
        },
    })
}

struct TmdbTitleDetails {
    directors: Vec<CreditEntry>,
    cast: Vec<CreditEntry>,
    images: Vec<String>,
    summary: String,
    streaming: String,
}

fn tmdb_title_credits(imdb_id: &str, media_type: &str) -> Result<TmdbTitleDetails, String> {
    let find_url = format!("https://api.themoviedb.org/3/find/{imdb_id}?external_source=imdb_id");
    let found: serde_json::Value =
        serde_json::from_str(&tmdb_get(&find_url)?).map_err(|e| format!("TMDB find parse: {e}"))?;
    let (result_type, path_type) = if matches!(media_type, "tvSeries" | "tvMiniSeries") {
        ("tv_results", "tv")
    } else {
        ("movie_results", "movie")
    };
    let tmdb_id = found[result_type]
        .as_array()
        .and_then(|items| items.first())
        .and_then(|item| item["id"].as_i64())
        .ok_or("TMDB did not find this title")?;
    let detail_url = format!(
        "https://api.themoviedb.org/3/{path_type}/{tmdb_id}?append_to_response=credits,images,watch%2Fproviders&include_image_language=en,null"
    );
    let detail: serde_json::Value = serde_json::from_str(&tmdb_get(&detail_url)?)
        .map_err(|e| format!("TMDB title detail parse: {e}"))?;
    let (directors, cast) = parse_tmdb_title_credits_value(&detail["credits"])?;
    let images = parse_tmdb_title_images_value(&detail["images"]);
    let summary = detail["overview"]
        .as_str()
        .map(str::to_string)
        .unwrap_or_default();
    let region = tmdb_watch_region();
    let streaming = if detail["watch/providers"].is_null() {
        format!("Streaming provider lookup failed for {region}.")
    } else {
        parse_tmdb_watch_providers_value(&detail["watch/providers"], &region)
    };

    Ok(TmdbTitleDetails {
        directors,
        cast,
        images,
        summary,
        streaming,
    })
}

// Join the `name` fields of a schema.org Person array (from JSON-LD). When
// `limit` is Some, keep only that many names and append an ellipsis when there
// are more.
#[cfg(test)]
fn jsonld_person_names(v: &serde_json::Value, limit: Option<usize>) -> String {
    let Some(arr) = v.as_array() else {
        return String::new();
    };
    let mut names: Vec<String> = arr
        .iter()
        .filter_map(|p| p["name"].as_str())
        .map(|s| s.to_string())
        .collect();
    if let Some(lim) = limit.filter(|lim| names.len() > *lim) {
        names.truncate(lim);
        names.push("…".to_string());
    }
    names.join(", ")
}

// ---------- App wiring ----------

fn fmt_votes(n: i64) -> String {
    // Manual thousands grouping (Rust format strings don't support ',')
    let s = n.to_string();
    let bytes: Vec<u8> = s.as_bytes().to_vec();
    let mut out = String::with_capacity(s.len() + s.len() / 3);
    for (i, b) in bytes.iter().enumerate() {
        if i > 0 && (bytes.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(*b as char);
    }
    out
}

// Fetch all four sources for one movie. Used by the pick-worker and by the
// --full-test debug flag, so both exercise identical logic.
#[derive(Clone)]
struct AllScores {
    imdb_score: String,
    imdb_detail: String,
    rt_score: String,
    rt_detail: String,
    mc_score: String,
    mc_detail: String,
    lb_score: String,
    lb_detail: String,
    // Director + cast as structured rows so the UI can render each name
    // individually (and make them clickable). `character` is empty for the
    // keyless Letterboxd path; TMDB would fill it in.
    director: Vec<CreditEntry>,
    cast: Vec<CreditEntry>,
    images: Vec<String>,
    summary: String,
    streaming: String,
}

fn fetch_all_scores(
    title: &str,
    year: &str,
    tt_id: &str,
    media_type: &str,
    cancellation: Option<(&AtomicU64, u64)>,
) -> AllScores {
    let cancelled = || {
        cancellation.is_some_and(|(generation, expected)| !request_is_current(generation, expected))
    };
    let (imdb_result, rt_result, mc_result, lb_result, tmdb_result) = std::thread::scope(|scope| {
        let imdb = scope.spawn(|| {
            if cancelled() {
                return ("-".to_string(), "IMDb: request cancelled".to_string());
            }
            match imdb_rating(tt_id) {
                Ok((r, v)) => (format!("{r:.1}/10"), fmt_votes(v)),
                Err(e) => ("-".to_string(), format!("IMDb: {e}")),
            }
        });
        let rt = scope.spawn(|| {
            if cancelled() {
                return ("-".to_string(), "RT: request cancelled".to_string());
            }
            let url = rt_resolve(title, year, media_type).ok().flatten();
            if cancelled() {
                return ("-".to_string(), "RT: request cancelled".to_string());
            }
            match url.and_then(|url| rt_scores(&url).ok()) {
                Some(s) => {
                    let cert = if s.certified { "Certified Fresh" } else { "" };
                    (
                        s.tomatometer,
                        format!(
                            "{cert} {} critics | Audience {}",
                            s.critic_count, s.audience
                        )
                        .trim()
                        .to_string(),
                    )
                }
                None => ("-".to_string(), "RT: not found".to_string()),
            }
        });
        let mc = scope.spawn(|| {
            if cancelled() {
                return ("-".to_string(), "Metacritic: request cancelled".to_string());
            }
            let url = mc_resolve(title, year, media_type).ok().flatten();
            if cancelled() {
                return ("-".to_string(), "Metacritic: request cancelled".to_string());
            }
            match url.and_then(|url| mc_scores(&url).ok()) {
                Some(s) => (
                    format!("{}/100", s.metascore),
                    format!("{} | {} reviews", s.quality, s.review_count),
                ),
                None => ("-".to_string(), "Metacritic: not found".to_string()),
            }
        });
        let lb = scope.spawn(|| {
            if cancelled() {
                return (
                    "-".to_string(),
                    "Letterboxd: request cancelled".to_string(),
                    Vec::new(),
                    Vec::new(),
                );
            }
            match lb_resolve(title, year).ok().flatten() {
                Some(page) => {
                    let score = lb_scores_from_movie(&page.movie);
                    let (director, cast) = lb_credits_from_movie(&page.movie);
                    (
                        format!("{:.1}/{}", score.rating, score.best),
                        format!("{} ratings", fmt_votes(score.rating_count)),
                        director,
                        cast,
                    )
                }
                None => (
                    "-".to_string(),
                    "Letterboxd: not found".to_string(),
                    Vec::new(),
                    Vec::new(),
                ),
            }
        });
        let tmdb = scope.spawn(|| {
            if cancelled() {
                return Err("TMDB: request cancelled".to_string());
            }
            if tmdb_api_key().is_ok() {
                tmdb_title_credits(tt_id, media_type)
            } else {
                Err(
                    "Add TMDB credential in Help > TMDB Settings to load streaming platforms."
                        .to_string(),
                )
            }
        });
        (
            imdb.join().unwrap(),
            rt.join().unwrap(),
            mc.join().unwrap(),
            lb.join().unwrap(),
            tmdb.join().unwrap(),
        )
    });

    let (imdb_score, imdb_detail) = imdb_result;
    let (rt_score, rt_detail) = rt_result;
    let (mc_score, mc_detail) = mc_result;
    let (lb_score, lb_detail, mut director, mut cast) = lb_result;
    let mut images = Vec::new();
    let mut summary = String::new();
    let mut streaming = if tmdb_api_key().is_ok() {
        "Streaming provider lookup unavailable for this title.".to_string()
    } else {
        "Add TMDB credential in Help > TMDB Settings to load streaming platforms.".to_string()
    };
    if let Ok(details) = tmdb_result {
        if !details.directors.is_empty() {
            director = details.directors;
        }
        if !details.cast.is_empty() {
            cast = details.cast;
        }
        images = details.images;
        summary = details.summary;
        if !details.streaming.trim().is_empty() {
            streaming = details.streaming;
        }
    }

    AllScores {
        imdb_score,
        imdb_detail,
        rt_score,
        rt_detail,
        mc_score,
        mc_detail,
        lb_score,
        lb_detail,
        director,
        cast,
        images,
        summary,
        streaming,
    }
}

fn clear_topic_ui(ui: &AppWindow, item: &SuggestItem) {
    let is_person = item.media_type == "person";
    ui.set_movie_title(SharedString::from(item.title.clone()));
    ui.set_movie_year(SharedString::from(item.year.clone()));
    ui.set_detail_mode(SharedString::from(if is_person {
        "person"
    } else {
        "title"
    }));
    ui.set_loading(true);
    ui.set_imdb_score("-".into());
    ui.set_imdb_detail(SharedString::from(""));
    ui.set_rt_score("-".into());
    ui.set_rt_detail(SharedString::from(""));
    ui.set_mc_score("-".into());
    ui.set_mc_detail(SharedString::from(""));
    ui.set_lb_score("-".into());
    ui.set_lb_detail(SharedString::from(""));
    ui.set_director_entries(ModelRc::from(Rc::new(VecModel::from(
        Vec::<CreditPerson>::new(),
    ))));
    ui.set_cast_entries(ModelRc::from(Rc::new(VecModel::from(
        Vec::<CreditPerson>::new(),
    ))));
    ui.set_filmography(SharedString::from(""));
    ui.set_summary(SharedString::from(""));
    ui.set_streaming_platforms(SharedString::from(""));
    ui.set_filmography_entries(ModelRc::from(Rc::new(VecModel::from(
        Vec::<FilmographyItem>::new(),
    ))));
    ui.set_gallery_images(ModelRc::from(Rc::new(VecModel::from(
        Vec::<GalleryImage>::new(),
    ))));
    ui.set_status_text(SharedString::from(if is_person {
        "Fetching filmography..."
    } else {
        "Fetching ratings..."
    }));
}

#[derive(Clone)]
enum CachedTopic {
    Title {
        scores: AllScores,
        gallery_paths: Vec<PathBuf>,
    },
    Person {
        filmography: PersonFilmography,
        gallery_paths: Vec<PathBuf>,
    },
}

fn topic_cache_key(item: &SuggestItem) -> String {
    format!("{}:{}", item.media_type, item.id)
}

fn apply_person_topic(ui: &AppWindow, f: PersonFilmography, gallery_paths: Vec<PathBuf>) {
    let caption = f.name.clone();
    ui.set_filmography(SharedString::from(format!("{} — {}", f.name, f.department)));
    ui.set_summary(SharedString::from(f.biography.clone()));
    ui.set_streaming_platforms(SharedString::from(""));
    ui.set_filmography_entries(ModelRc::from(Rc::new(VecModel::from(ui_filmography(&f)))));
    ui.set_gallery_images(ModelRc::from(Rc::new(VecModel::from(ui_gallery(
        gallery_paths,
        &caption,
    )))));
}

fn apply_title_topic(
    ui: &AppWindow,
    scores: AllScores,
    gallery_paths: Vec<PathBuf>,
    caption: &str,
) {
    ui.set_imdb_score(SharedString::from(scores.imdb_score));
    ui.set_imdb_detail(SharedString::from(scores.imdb_detail));
    ui.set_rt_score(SharedString::from(scores.rt_score));
    ui.set_rt_detail(SharedString::from(scores.rt_detail));
    ui.set_mc_score(SharedString::from(scores.mc_score));
    ui.set_mc_detail(SharedString::from(scores.mc_detail));
    ui.set_lb_score(SharedString::from(scores.lb_score));
    ui.set_lb_detail(SharedString::from(scores.lb_detail));
    ui.set_summary(SharedString::from(scores.summary));
    ui.set_streaming_platforms(SharedString::from(scores.streaming));
    ui.set_director_entries(ModelRc::from(Rc::new(VecModel::from(
        scores
            .director
            .into_iter()
            .map(ui_credit)
            .collect::<Vec<_>>(),
    ))));
    ui.set_cast_entries(ModelRc::from(Rc::new(VecModel::from(
        scores.cast.into_iter().map(ui_credit).collect::<Vec<_>>(),
    ))));
    ui.set_gallery_images(ModelRc::from(Rc::new(VecModel::from(ui_gallery(
        gallery_paths,
        caption,
    )))));
}

fn load_topic(
    ui_weak: slint::Weak<AppWindow>,
    item: SuggestItem,
    topic_cache: Arc<Mutex<BoundedCache<String, CachedTopic>>>,
    topic_generation: Arc<AtomicU64>,
) {
    let generation = topic_generation.fetch_add(1, Ordering::SeqCst) + 1;
    let Some(ui) = ui_weak.upgrade() else { return };
    clear_topic_ui(&ui, &item);
    let cache_key = topic_cache_key(&item);
    if let Some(cached) = topic_cache.lock().unwrap().get_cloned(&cache_key) {
        match cached {
            CachedTopic::Person {
                filmography,
                gallery_paths,
            } => {
                apply_person_topic(&ui, filmography, gallery_paths);
            }
            CachedTopic::Title {
                scores,
                gallery_paths,
            } => {
                apply_title_topic(&ui, scores, gallery_paths, &item.title);
            }
        }
        ui.set_loading(false);
        ui.set_status_text(SharedString::from("Loaded from cache"));
        return;
    }
    drop(ui);

    std::thread::spawn(move || {
        let _permit = acquire_worker_slot();
        if item.media_type == "person" {
            let result = tmdb_person_filmography(&item.id);
            if !request_is_current(&topic_generation, generation) {
                return;
            }
            let f = match result {
                Ok(f) => f,
                Err(e) => {
                    let _ = slint::invoke_from_event_loop(move || {
                        if !request_is_current(&topic_generation, generation) {
                            return;
                        }
                        let Some(ui) = ui_weak.upgrade() else { return };
                        ui.set_filmography(SharedString::from(format!(
                            "Person filmography unavailable: {e}"
                        )));
                        ui.set_status_text(SharedString::from(format!("Filmography failed: {e}")));
                        ui.set_loading(false);
                    });
                    return;
                }
            };

            let first_ui = ui_weak.clone();
            let first_generation = topic_generation.clone();
            let first_filmography = f.clone();
            let _ = slint::invoke_from_event_loop(move || {
                if !request_is_current(&first_generation, generation) {
                    return;
                }
                let Some(ui) = first_ui.upgrade() else { return };
                apply_person_topic(&ui, first_filmography, Vec::new());
                ui.set_loading(false);
                ui.set_status_text(SharedString::from("Details loaded; loading gallery..."));
            });

            let gallery_paths = download_gallery(&f.images, Some((&topic_generation, generation)));
            if !request_is_current(&topic_generation, generation) {
                return;
            }
            let gallery_ui = ui_weak.clone();
            let gallery_cache = topic_cache.clone();
            let gallery_generation = topic_generation.clone();
            let gallery_key = cache_key.clone();
            let _ = slint::invoke_from_event_loop(move || {
                if !request_is_current(&gallery_generation, generation) {
                    return;
                }
                let Some(ui) = gallery_ui.upgrade() else {
                    return;
                };
                gallery_cache.lock().unwrap().insert(
                    gallery_key,
                    CachedTopic::Person {
                        filmography: f.clone(),
                        gallery_paths: gallery_paths.clone(),
                    },
                );
                ui.set_gallery_images(ModelRc::from(Rc::new(VecModel::from(ui_gallery(
                    gallery_paths,
                    &f.name,
                )))));
                ui.set_status_text(SharedString::from("Done"));
            });
        } else {
            let scores = fetch_all_scores(
                &item.title,
                &item.year,
                &item.id,
                &item.media_type,
                Some((&topic_generation, generation)),
            );
            if !request_is_current(&topic_generation, generation) {
                return;
            }
            let gallery_caption = item.title.clone();
            let first_ui = ui_weak.clone();
            let first_generation = topic_generation.clone();
            let first_scores = scores.clone();
            let first_caption = gallery_caption.clone();
            let _ = slint::invoke_from_event_loop(move || {
                if !request_is_current(&first_generation, generation) {
                    return;
                }
                let Some(ui) = first_ui.upgrade() else { return };
                apply_title_topic(&ui, first_scores, Vec::new(), &first_caption);
                ui.set_loading(false);
                ui.set_status_text(SharedString::from("Ratings loaded; loading gallery..."));
            });

            let gallery_paths =
                download_gallery(&scores.images, Some((&topic_generation, generation)));
            if !request_is_current(&topic_generation, generation) {
                return;
            }
            let gallery_ui = ui_weak.clone();
            let gallery_cache = topic_cache.clone();
            let gallery_generation = topic_generation.clone();
            let gallery_key = cache_key.clone();
            let _ = slint::invoke_from_event_loop(move || {
                if !request_is_current(&gallery_generation, generation) {
                    return;
                }
                let Some(ui) = gallery_ui.upgrade() else {
                    return;
                };
                gallery_cache.lock().unwrap().insert(
                    gallery_key,
                    CachedTopic::Title {
                        scores: scores.clone(),
                        gallery_paths: gallery_paths.clone(),
                    },
                );
                ui.set_gallery_images(ModelRc::from(Rc::new(VecModel::from(ui_gallery(
                    gallery_paths,
                    &gallery_caption,
                )))));
                ui.set_status_text(SharedString::from("Done"));
            });
        }
    });
}

fn publish_search_results(ui: &AppWindow, items: &[SuggestItem], mode: &str, cached: bool) {
    let candidates: Vec<Candidate> = items
        .iter()
        .map(|it| Candidate {
            id: SharedString::from(it.id.clone()),
            title: SharedString::from(it.title.clone()),
            year: SharedString::from(it.year.clone()),
            actors: SharedString::from(it.actors.clone()),
            media_type: SharedString::from(it.media_type.clone()),
        })
        .collect();
    let noun = if mode == "person" {
        "person(s)"
    } else {
        "match(es)"
    };
    let suffix = if cached { " (cached)" } else { "" };
    ui.set_status_text(SharedString::from(format!(
        "{} {noun} found — pick one{suffix}",
        candidates.len()
    )));
    ui.set_candidates(ModelRc::from(Rc::new(VecModel::from(candidates))));
    ui.set_selected_index(-1);
    ui.set_loading(false);
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Debug helper: exercise the Letterboxd resolve+score pipeline without the
    // GUI (returns before AppWindow::new(), so no display is required).
    //   movie-grader --lb-test "Inception" 2010
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.first().map(|s| s == "--lb-test").unwrap_or(false) {
        let title = args.get(1).map(|s| s.as_str()).unwrap_or("Inception");
        let year = args.get(2).map(|s| s.as_str()).unwrap_or("");
        match lb_resolve(title, year) {
            Ok(Some(page)) => {
                println!("resolved: {}", page.url);
                match lb_scores(&page.body) {
                    Ok(s) => println!(
                        "rating: {:.2}/{} ({} ratings)",
                        s.rating, s.best, s.rating_count
                    ),
                    Err(e) => println!("scores error: {e}"),
                }
            }
            Ok(None) => println!("not found"),
            Err(e) => println!("error: {e}"),
        }
        return Ok(());
    }

    // Debug helper: run the FULL pipeline (IMDb suggest -> pick first match ->
    // fetch all four sources) for a query, without the GUI.
    //   movie-grader --full-test "Inception"
    if args.first().map(|s| s == "--full-test").unwrap_or(false) {
        let query = args.get(1).map(|s| s.as_str()).unwrap_or("Inception");
        // Optional second arg: "movie" | "tv" | "person" (default: all IMDb).
        let mode = args.get(2).map(|s| s.as_str()).unwrap_or("");
        let items = if mode == "person" {
            tmdb_person_search(query)?
        } else {
            filter_by_mode(&imdb_suggest(query)?, mode)
        };
        if items.is_empty() {
            println!("no {mode} candidates for {query:?}");
            return Ok(());
        }
        println!("{mode} candidates for {query:?}:");
        for (i, c) in items.iter().take(5).enumerate() {
            println!("  [{i}] {} ({}) [{}]", c.title, c.year, c.media_type);
        }
        let pick = &items[0];
        println!(
            "\nPicking {} ({}) [{}]",
            pick.title, pick.year, pick.media_type
        );
        if mode == "person" {
            let f = tmdb_person_filmography(&pick.id)?;
            println!("{}", format_filmography(&f));
        } else {
            let s = fetch_all_scores(&pick.title, &pick.year, &pick.id, &pick.media_type, None);
            println!("  IMDb:        {:<10} {}", s.imdb_score, s.imdb_detail);
            println!("  RT:          {:<10} {}", s.rt_score, s.rt_detail);
            println!("  Metacritic:  {:<10} {}", s.mc_score, s.mc_detail);
            println!("  Letterboxd:  {:<10} {}", s.lb_score, s.lb_detail);
            println!("  Streaming:   {}", s.streaming);
            let dir_names = s
                .director
                .iter()
                .map(|c| c.name.clone())
                .collect::<Vec<_>>()
                .join(", ");
            let cast_names = s
                .cast
                .iter()
                .map(|c| c.name.clone())
                .collect::<Vec<_>>()
                .join(", ");
            println!("  Director:    {dir_names:<10} ");
            println!("  Cast:        {cast_names:<10} ");
        }
        return Ok(());
    }

    // Debug helper: verify a top-list query without opening the GUI.
    //   movie-grader --top-test movie Animation
    if args.first().map(|s| s == "--top-test").unwrap_or(false) {
        let media = args.get(1).map(|s| s.as_str()).unwrap_or("movie");
        let genre = args.get(2).map(|s| s.as_str()).unwrap_or("");
        let items = imdb_top_list(media, genre)?;
        println!("{media} {genre} top list: {} entries", items.len());
        for item in items.iter().take(5) {
            println!(
                "  {} ({}) [{}] {}",
                item.title, item.year, item.media_type, item.actors
            );
        }
        return Ok(());
    }

    let ui = AppWindow::new()?;

    #[cfg(all(unix, not(target_vendor = "apple")))]
    if let Err(err) = slint::set_xdg_app_id("movie-grader") {
        eprintln!("warning: failed to set xdg app id: {err}");
    }

    ui.window().set_maximized(true);

    ui.set_search_options(ModelRc::from(Rc::new(VecModel::from(vec![
        SharedString::from("Movie"),
        SharedString::from("TV"),
        SharedString::from("Person"),
    ]))));
    ui.set_search_mode(SharedString::from("movie"));
    ui.set_tmdb_configured(tmdb_api_key().is_ok());
    ui.set_candidates(ModelRc::from(Rc::new(VecModel::from(
        Vec::<Candidate>::new(),
    ))));
    ui.set_filmography_entries(ModelRc::from(Rc::new(VecModel::from(
        Vec::<FilmographyItem>::new(),
    ))));
    ui.set_gallery_images(ModelRc::from(Rc::new(VecModel::from(
        Vec::<GalleryImage>::new(),
    ))));
    ui.set_font_scale(1.5);
    ui.set_font_scale_label(SharedString::from("150%"));

    // Search and fully-rendered topic data stay in memory for instant back/forth navigation.
    let suggest_cache: Arc<Mutex<Vec<SuggestItem>>> = Arc::new(Mutex::new(Vec::new()));
    let search_results_cache = Arc::new(Mutex::new(BoundedCache::<String, Vec<SuggestItem>>::new(
        SEARCH_CACHE_LIMIT,
    )));
    let person_lookup_cache = Arc::new(Mutex::new(BoundedCache::<String, SuggestItem>::new(
        PERSON_CACHE_LIMIT,
    )));
    let topic_cache = Arc::new(Mutex::new(BoundedCache::<String, CachedTopic>::new(
        TOPIC_CACHE_LIMIT,
    )));
    let request_generation = Arc::new(AtomicU64::new(0));
    let topic_generation = Arc::new(AtomicU64::new(0));

    {
        let ui_weak = ui.as_weak();
        let suggest_cache = suggest_cache.clone();
        let search_results_cache = search_results_cache.clone();
        let person_lookup_cache = person_lookup_cache.clone();
        let request_generation = request_generation.clone();
        ui.on_search(move |query, mode| {
            let query = query.to_string();
            if query.trim().is_empty() {
                request_generation.fetch_add(1, Ordering::SeqCst);
                if let Some(ui) = ui_weak.upgrade() {
                    ui.set_loading(false);
                    ui.set_status_text(SharedString::from("Enter a search term."));
                }
                return;
            }
            let generation = request_generation.fetch_add(1, Ordering::SeqCst) + 1;
            let mode = mode.to_string();
            if let Some(ui) = ui_weak.upgrade() {
                ui.set_results_title(SharedString::from("Results"));
            }
            let cache_key = format!("{}:{}", mode, query.trim().to_lowercase());
            if let Some(items) = search_results_cache.lock().unwrap().get_cloned(&cache_key) {
                if let Some(ui) = ui_weak.upgrade() {
                    *suggest_cache.lock().unwrap() = items.clone();
                    publish_search_results(&ui, &items, &mode, true);
                }
                return;
            }
            if mode == "person" && tmdb_api_key().is_err() {
                ui_weak
                    .upgrade()
                    .expect("AppWindow gone")
                    .set_status_text(SharedString::from(
                        "Person search needs a TMDB credential — open Help > TMDB settings.",
                    ));
                ui_weak
                    .upgrade()
                    .expect("AppWindow gone")
                    .set_loading(false);
                return;
            }
            ui_weak.upgrade().expect("AppWindow gone").set_loading(true);
            let ui = ui_weak.clone();
            let suggest_cache = suggest_cache.clone();
            let search_results_cache = search_results_cache.clone();
            let person_lookup_cache = person_lookup_cache.clone();
            let request_generation = request_generation.clone();
            std::thread::spawn(move || {
                let _permit = acquire_worker_slot();
                let result = if mode == "person" {
                    tmdb_person_search(&query)
                } else {
                    imdb_suggest(&query).map(|items| filter_by_mode(&items, &mode))
                };
                let _ = slint::invoke_from_event_loop(move || {
                    if request_generation.load(Ordering::SeqCst) != generation {
                        return;
                    }
                    let Some(ui) = ui.upgrade() else { return };
                    match result {
                        Ok(items) => {
                            search_results_cache
                                .lock()
                                .unwrap()
                                .insert(cache_key, items.clone());
                            if mode == "person" {
                                let mut lookup = person_lookup_cache.lock().unwrap();
                                for item in &items {
                                    lookup.insert(item.title.trim().to_lowercase(), item.clone());
                                }
                            }
                            *suggest_cache.lock().unwrap() = items.clone();
                            publish_search_results(&ui, &items, &mode, false);
                        }
                        Err(e) => {
                            ui.set_status_text(SharedString::from(format!("Search failed: {e}")));
                            ui.set_loading(false);
                        }
                    }
                });
            });
        });
    }

    let navigation_history: Arc<Mutex<Vec<SuggestItem>>> = Arc::new(Mutex::new(Vec::new()));
    let current_topic: Arc<Mutex<Option<SuggestItem>>> = Arc::new(Mutex::new(None));

    {
        let ui_weak = ui.as_weak();
        let suggest_cache = suggest_cache.clone();
        let search_results_cache = search_results_cache.clone();
        let request_generation = request_generation.clone();
        ui.on_top_list(move |media, genre| {
            let media = media.to_string();
            let genre = genre.to_string();
            let generation = request_generation.fetch_add(1, Ordering::SeqCst) + 1;
            let cache_key = format!("top:{}:{}", media, genre.to_lowercase());
            let title = format!(
                "Top {}{} — IMDb",
                if media == "tv" { "TV" } else { "Movies" },
                if genre.is_empty() {
                    String::new()
                } else {
                    format!(" · {genre}")
                }
            );
            if let Some(ui) = ui_weak.upgrade() {
                ui.set_search_mode(SharedString::from(media.as_str()));
                ui.set_query_text(SharedString::from(""));
                ui.set_results_title(SharedString::from(title));
            }
            if let Some(items) = search_results_cache.lock().unwrap().get_cloned(&cache_key) {
                if let Some(ui) = ui_weak.upgrade() {
                    *suggest_cache.lock().unwrap() = items.clone();
                    publish_search_results(&ui, &items, &media, true);
                }
                return;
            }
            if let Some(ui) = ui_weak.upgrade() {
                ui.set_loading(true);
                ui.set_status_text(SharedString::from("Loading top list..."));
            }
            let ui = ui_weak.clone();
            let suggest_cache = suggest_cache.clone();
            let search_results_cache = search_results_cache.clone();
            let request_generation = request_generation.clone();
            std::thread::spawn(move || {
                let _permit = acquire_worker_slot();
                let result = imdb_top_list(&media, &genre);
                let _ = slint::invoke_from_event_loop(move || {
                    if request_generation.load(Ordering::SeqCst) != generation {
                        return;
                    }
                    let Some(ui) = ui.upgrade() else { return };
                    match result {
                        Ok(items) => {
                            search_results_cache
                                .lock()
                                .unwrap()
                                .insert(cache_key, items.clone());
                            *suggest_cache.lock().unwrap() = items.clone();
                            publish_search_results(&ui, &items, &media, false);
                        }
                        Err(e) => {
                            ui.set_loading(false);
                            ui.set_status_text(SharedString::from(format!("Top list failed: {e}")));
                        }
                    }
                });
            });
        });
    }

    {
        let ui_weak = ui.as_weak();
        let suggest_cache = suggest_cache.clone();
        let history = navigation_history.clone();
        let current = current_topic.clone();
        let topic_cache = topic_cache.clone();
        let topic_generation = topic_generation.clone();
        ui.on_pick_candidate(move |index| {
            let index = index as usize;
            let item = suggest_cache.lock().unwrap().get(index).cloned();
            let Some(item) = item else { return };
            if let Some(previous) = current.lock().unwrap().clone() {
                push_bounded(&mut history.lock().unwrap(), previous, HISTORY_LIMIT);
            }
            *current.lock().unwrap() = Some(item.clone());
            if let Some(ui) = ui_weak.upgrade() {
                ui.set_selected_index(index as i32);
                ui.set_can_go_back(!history.lock().unwrap().is_empty());
            }
            load_topic(
                ui_weak.clone(),
                item,
                topic_cache.clone(),
                topic_generation.clone(),
            );
        });
    }

    // Clickable director/cast names: resolve the person, then load as a normal topic.
    {
        let ui_click = ui.as_weak();
        let history = navigation_history.clone();
        let current = current_topic.clone();
        let topic_cache = topic_cache.clone();
        let topic_generation = topic_generation.clone();
        let person_lookup_cache = person_lookup_cache.clone();
        ui.on_click_person(move |name, tmdb_id| {
            let name = name.to_string();
            let tmdb_id = tmdb_id.to_string();
            if name.trim().is_empty() {
                return;
            }
            let lookup_key = name.trim().to_lowercase();
            let person = if !tmdb_id.trim().is_empty() {
                Some(SuggestItem {
                    id: tmdb_id,
                    title: name.clone(),
                    year: String::new(),
                    actors: String::new(),
                    media_type: "person".to_string(),
                })
            } else {
                person_lookup_cache.lock().unwrap().get_cloned(&lookup_key)
            };
            if let Some(person) = person {
                person_lookup_cache
                    .lock()
                    .unwrap()
                    .insert(lookup_key, person.clone());
                if let Some(previous) = current.lock().unwrap().clone() {
                    push_bounded(&mut history.lock().unwrap(), previous, HISTORY_LIMIT);
                }
                *current.lock().unwrap() = Some(person.clone());
                if let Some(ui) = ui_click.upgrade() {
                    ui.set_can_go_back(true);
                    ui.set_selected_index(-1);
                }
                load_topic(
                    ui_click.clone(),
                    person,
                    topic_cache.clone(),
                    topic_generation.clone(),
                );
                return;
            }
            let generation = topic_generation.fetch_add(1, Ordering::SeqCst) + 1;
            if let Some(ui) = ui_click.upgrade() {
                ui.set_loading(true);
                ui.set_status_text(SharedString::from("Finding person..."));
            }
            let ui_for_result = ui_click.clone();
            let history = history.clone();
            let current = current.clone();
            let topic_cache = topic_cache.clone();
            let topic_generation = topic_generation.clone();
            let person_lookup_cache = person_lookup_cache.clone();
            std::thread::spawn(move || {
                let _permit = acquire_worker_slot();
                let result = tmdb_person_search(&name).and_then(|matches| {
                    matches
                        .into_iter()
                        .next()
                        .ok_or_else(|| "No TMDB person matched that name".to_string())
                });
                let _ = slint::invoke_from_event_loop(move || {
                    if topic_generation.load(Ordering::SeqCst) != generation {
                        return;
                    }
                    let Some(ui) = ui_for_result.upgrade() else {
                        return;
                    };
                    match result {
                        Ok(person) => {
                            person_lookup_cache
                                .lock()
                                .unwrap()
                                .insert(person.title.trim().to_lowercase(), person.clone());
                            if let Some(previous) = current.lock().unwrap().clone() {
                                push_bounded(&mut history.lock().unwrap(), previous, HISTORY_LIMIT);
                            }
                            *current.lock().unwrap() = Some(person.clone());
                            ui.set_can_go_back(true);
                            ui.set_selected_index(-1);
                            load_topic(
                                ui_for_result.clone(),
                                person,
                                topic_cache.clone(),
                                topic_generation.clone(),
                            );
                        }
                        Err(e) => {
                            ui.set_loading(false);
                            ui.set_status_text(SharedString::from(format!(
                                "Person search failed: {e}"
                            )));
                        }
                    }
                });
            });
        });
    }

    {
        let ui_credit = ui.as_weak();
        let history = navigation_history.clone();
        let current = current_topic.clone();
        let topic_cache = topic_cache.clone();
        let topic_generation = topic_generation.clone();
        ui.on_click_credit(move |tmdb_id, media_type| {
            let ui = ui_credit.clone();
            let history = history.clone();
            let current = current.clone();
            let topic_cache = topic_cache.clone();
            let topic_generation = topic_generation.clone();
            let tmdb_id = tmdb_id.to_string();
            let media_type = media_type.to_string();
            let generation = topic_generation.fetch_add(1, Ordering::SeqCst) + 1;
            if let Some(window) = ui.upgrade() {
                window.set_loading(true);
                window.set_status_text(SharedString::from("Loading selected credit..."));
            }
            std::thread::spawn(move || {
                let _permit = acquire_worker_slot();
                let result = tmdb_credit_topic(&tmdb_id, &media_type);
                let _ = slint::invoke_from_event_loop(move || {
                    if topic_generation.load(Ordering::SeqCst) != generation {
                        return;
                    }
                    match result {
                        Ok(topic) => {
                            if let Some(previous) = current.lock().unwrap().clone() {
                                push_bounded(&mut history.lock().unwrap(), previous, HISTORY_LIMIT);
                            }
                            *current.lock().unwrap() = Some(topic.clone());
                            if let Some(window) = ui.upgrade() {
                                window.set_can_go_back(true);
                                window.set_selected_index(-1);
                            }
                            load_topic(ui, topic, topic_cache.clone(), topic_generation.clone());
                        }
                        Err(e) => {
                            if let Some(window) = ui.upgrade() {
                                window.set_loading(false);
                                window.set_status_text(SharedString::from(format!(
                                    "Could not open credit: {e}"
                                )));
                            }
                        }
                    }
                });
            });
        });
    }

    {
        let ui_back = ui.as_weak();
        let history = navigation_history.clone();
        let current = current_topic.clone();
        let topic_cache = topic_cache.clone();
        let topic_generation = topic_generation.clone();
        ui.on_go_back(move || {
            let previous = history.lock().unwrap().pop();
            let Some(previous) = previous else { return };
            *current.lock().unwrap() = Some(previous.clone());
            if let Some(ui) = ui_back.upgrade() {
                ui.set_selected_index(-1);
                ui.set_can_go_back(!history.lock().unwrap().is_empty());
            }
            load_topic(
                ui_back.clone(),
                previous,
                topic_cache.clone(),
                topic_generation.clone(),
            );
        });
    }

    {
        let ui_weak = ui.as_weak();
        let search_results_cache = search_results_cache.clone();
        let person_lookup_cache = person_lookup_cache.clone();
        let topic_cache = topic_cache.clone();
        let request_generation = request_generation.clone();
        let topic_generation = topic_generation.clone();
        ui.on_save_tmdb_key(move |key| {
            let ui = ui_weak.upgrade().expect("AppWindow gone");
            match save_tmdb_api_key(key.as_str()) {
                Ok(()) => {
                    search_results_cache.lock().unwrap().clear();
                    person_lookup_cache.lock().unwrap().clear();
                    topic_cache.lock().unwrap().clear();
                    request_generation.fetch_add(1, Ordering::SeqCst);
                    topic_generation.fetch_add(1, Ordering::SeqCst);
                    ui.set_tmdb_key_input(SharedString::from(""));
                    ui.set_tmdb_configured(true);
                    ui.set_loading(false);
                    ui.set_tmdb_settings_status(SharedString::from(
                        "Credential saved securely. You can close this dialog.",
                    ));
                    ui.set_status_text(SharedString::from(
                        "TMDB credential saved securely in the system keyring",
                    ));
                }
                Err(e) => {
                    ui.set_tmdb_settings_status(SharedString::from(&e));
                    ui.set_status_text(SharedString::from(&e));
                }
            }
        });
    }

    {
        let ui_weak = ui.as_weak();
        let search_results_cache = search_results_cache.clone();
        let person_lookup_cache = person_lookup_cache.clone();
        let topic_cache = topic_cache.clone();
        let request_generation = request_generation.clone();
        let topic_generation = topic_generation.clone();
        ui.on_clear_tmdb_key(move || {
            let ui = ui_weak.upgrade().expect("AppWindow gone");
            match clear_tmdb_api_key() {
                Ok(()) => {
                    search_results_cache.lock().unwrap().clear();
                    person_lookup_cache.lock().unwrap().clear();
                    topic_cache.lock().unwrap().clear();
                    request_generation.fetch_add(1, Ordering::SeqCst);
                    topic_generation.fetch_add(1, Ordering::SeqCst);
                    ui.set_tmdb_key_input(SharedString::from(""));
                    ui.set_tmdb_configured(tmdb_api_key().is_ok());
                    ui.set_loading(false);
                    ui.set_tmdb_settings_status(SharedString::from(
                        "Saved credential removed from the system keyring.",
                    ));
                    ui.set_status_text(SharedString::from(
                        "Saved TMDB credential removed from the system keyring",
                    ));
                }
                Err(e) => {
                    ui.set_tmdb_settings_status(SharedString::from(&e));
                    ui.set_status_text(SharedString::from(&e));
                }
            }
        });
    }

    {
        let ui_weak = ui.as_weak();
        ui.on_increase_font(move || {
            let Some(ui) = ui_weak.upgrade() else { return };
            let next = (ui.get_font_scale() + 0.1).min(1.8);
            let label = format!("{}%", (next * 100.0).round() as i32);
            ui.set_font_scale(next);
            ui.set_font_scale_label(SharedString::from(label.clone()));
            ui.set_status_text(SharedString::from(format!("Font size set to {label}")));
        });
    }

    {
        let ui_weak = ui.as_weak();
        ui.on_decrease_font(move || {
            let Some(ui) = ui_weak.upgrade() else { return };
            let next = (ui.get_font_scale() - 0.1).max(0.8);
            let label = format!("{}%", (next * 100.0).round() as i32);
            ui.set_font_scale(next);
            ui.set_font_scale_label(SharedString::from(label.clone()));
            ui.set_status_text(SharedString::from(format!("Font size set to {label}")));
        });
    }

    {
        let ui_weak = ui.as_weak();
        ui.on_reset_font(move || {
            let Some(ui) = ui_weak.upgrade() else { return };
            ui.set_font_scale(1.5);
            ui.set_font_scale_label(SharedString::from("150%"));
            ui.set_status_text(SharedString::from("Font size reset to 150%"));
        });
    }

    ui.on_quit(|| {
        slint::quit_event_loop().expect("failed to quit Slint event loop");
    });

    ui.run()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounded_response_reads_reject_oversized_input() {
        let input = std::io::Cursor::new(vec![b'x'; 17]);
        assert!(read_bounded(input, 16, "test").is_err());
    }

    #[test]
    fn credential_redaction_handles_raw_and_encoded_values() {
        let key = "secret/key";
        let error = format!("request failed: {key} / {}", urlencoding(key));
        let redacted = redact_secret(&redact_secret(&error, key), &urlencoding(key));
        assert!(!redacted.contains("secret/key"));
        assert!(!redacted.contains("secret%2Fkey"));
    }

    #[test]
    fn bounded_cache_and_history_keep_latest_values() {
        let mut cache = BoundedCache::new(2);
        cache.insert(1, "one");
        cache.insert(2, "two");
        cache.insert(3, "three");
        assert_eq!(cache.get_cloned(&1), None);
        assert!(cache.get_cloned(&3).is_some());

        let mut history = vec![1, 2];
        push_bounded(&mut history, 3, 2);
        assert_eq!(history, vec![2, 3]);
    }
    #[test]
    fn slugify_matches_letterboxd_conventions() {
        // Rules verified against live letterboxd.com slugs (Dec 2026).
        assert_eq!(slugify("Inception"), "inception");
        assert_eq!(slugify("The Dark Knight"), "the-dark-knight");
        assert_eq!(slugify("Spider-Man: No Way Home"), "spider-man-no-way-home");
        assert_eq!(slugify("Monsters, Inc."), "monsters-inc");
        // Apostrophes are dropped WITHOUT a hyphen.
        assert_eq!(slugify("Don't Look Up"), "dont-look-up");
        assert_eq!(slugify("Schindler's List"), "schindlers-list");
        assert_eq!(slugify("It's a Wonderful Life"), "its-a-wonderful-life");
        // Accents are folded.
        assert_eq!(slugify("Amélie"), "amelie");
        // "&" becomes a hyphen.
        assert_eq!(slugify("Fast & Furious"), "fast-furious");
        // Full subtitle kept.
        assert_eq!(
            slugify("The Lord of the Rings: The Return of the King"),
            "the-lord-of-the-rings-the-return-of-the-king"
        );
    }

    #[test]
    fn names_match_handles_naming_drift_and_rejects_unrelated() {
        // Exact match.
        assert!(names_match("Inception", "Inception"));
        // IMDb/LB drift: LB name is a token subset of the IMDb title.
        assert!(names_match(
            "Star Wars: Episode VIII - The Last Jedi",
            "Star Wars: The Last Jedi"
        ));
        // Same-name remakes still "match" on name alone (year guard is separate).
        assert!(names_match("Dune", "Dune"));
        // Unrelated titles must NOT match.
        assert!(!names_match("Inception", "The Dark Knight"));
        // Subset match: "Dune" is a token subset of "Dune: Part Two" (the year
        // guard in lb_resolve is what keeps these from being confused).
        assert!(names_match("Dune", "Dune: Part Two"));
    }

    #[test]
    fn page_year_extracts_release_year() {
        let body =
            "<title>&lrm;Inception (2010) directed by Christopher Nolan &bull; Letterboxd</title>";
        assert_eq!(page_year(body).as_deref(), Some("2010"));
        let no_year = "<title>Some Film directed by Someone &bull; Letterboxd</title>";
        assert_eq!(page_year(no_year), None);
    }

    #[test]
    fn media_slug_path_selects_tv_vs_movie() {
        assert_eq!(media_slug_path("tvSeries"), "/tv/");
        assert_eq!(media_slug_path("tvMiniSeries"), "/tv/");
        assert_eq!(media_slug_path("movie"), "/movie/");
        assert_eq!(media_slug_path(""), "/movie/");
    }

    #[test]
    fn jsonld_person_names_joins_and_truncates() {
        let directors: serde_json::Value =
            serde_json::from_str(r#"[{"@type":"Person","name":"Christopher Nolan"}]"#).unwrap();
        assert_eq!(jsonld_person_names(&directors, None), "Christopher Nolan");

        let cast: serde_json::Value =
            serde_json::from_str(r#"[{"name":"A"},{"name":"B"},{"name":"C"},{"name":"D"}]"#)
                .unwrap();
        // Limit to 2 -> truncates and appends an ellipsis.
        assert_eq!(jsonld_person_names(&cast, Some(2)), "A, B, …");
        // No limit keeps all names.
        assert_eq!(jsonld_person_names(&cast, None), "A, B, C, D");
        // Empty/missing -> empty string.
        assert_eq!(jsonld_person_names(&serde_json::Value::Null, None), "");
    }

    // Person search is served by TMDB (IMDb has no accessible person API).
    // The pure parse/format helpers below are exercised with canned payloads.

    #[test]
    fn film_year_extracts_four_digit_year() {
        let movie = serde_json::json!({ "release_date": "2010-11-19" });
        assert_eq!(film_year(&movie), "2010");

        let show = serde_json::json!({ "first_air_date": "2008-01-23" });
        assert_eq!(film_year(&show), "2008");

        // Missing date -> empty string.
        let no_date = serde_json::json!({ "title": "X" });
        assert_eq!(film_year(&no_date), "");
    }

    #[test]
    fn parse_tmdb_persons_builds_person_rows() {
        let body = r#"{
            "page": 1,
            "results": [
                { "id": 1225, "name": "Christopher Nolan", "known_for_department": "Directing" },
                { "id": 3061, "name": "Mark Hamill", "known_for_department": "Acting" }
            ]
        }"#;
        let items = parse_tmdb_persons(body).unwrap();
        assert_eq!(items.len(), 2);
        // TMDB ids arrive as numbers and become strings.
        assert_eq!(items[0].id, "1225");
        assert_eq!(items[0].title, "Christopher Nolan");
        assert_eq!(items[0].media_type, "person");
        // The department is stashed in the actors field for display.
        assert_eq!(items[0].actors, "Directing");
        assert_eq!(items[1].id, "3061");
        assert_eq!(items[1].media_type, "person");
    }

    #[test]
    fn parse_tmdb_credits_separates_cast_and_directing() {
        let body = r#"{
            "name": "Christopher Nolan",
            "known_for_department": "Directing",
            "credits": {
                "cast": [
                    { "title": "Oppenheimer", "release_date": "2023-07-21", "character": "Voice", "vote_average": 8.1 },
                    { "title": "Memento", "release_date": "2000-09-05", "character": "Edward", "vote_average": 8.2 }
                ],
                "crew": [
                    { "title": "Inception", "release_date": "2010-07-16", "job": "Director", "vote_average": 8.8 },
                    { "title": "Interstellar", "release_date": "2014-11-07", "job": "Screenplay", "vote_average": 8.6 }
                ]
            }
        }"#;
        let (name, dept, cast, directed) = parse_tmdb_credits(body).unwrap();
        assert_eq!(name, "Christopher Nolan");
        assert_eq!(dept, "Directing");
        // Both cast entries (each has a character) are captured, with year + rating parsed.
        assert_eq!(cast.len(), 2);
        assert_eq!(cast[0].title, "Oppenheimer");
        assert_eq!(cast[0].year, "2023");
        assert_eq!(cast[0].role, "Voice");
        assert!((cast[0].rating - 8.1).abs() < 0.01);
        // Only the "Director" crew credit counts as directing; "Screenplay" is skipped.
        assert_eq!(directed.len(), 1);
        assert_eq!(directed[0].title, "Inception");
        assert_eq!(directed[0].year, "2010");
        assert_eq!(directed[0].role, "Directed");
    }

    #[test]
    fn parse_tmdb_title_credits_keeps_characters_and_directors() {
        let body = r#"{
            "cast": [
                {"id": 6193, "name": "Leonardo DiCaprio", "character": "Dom Cobb"},
                {"id": 24045, "name": "Joseph Gordon-Levitt", "character": "Arthur"}
            ],
            "crew": [
                {"id": 525, "name": "Christopher Nolan", "job": "Director"},
                {"id": 999, "name": "Someone Else", "job": "Producer"}
            ]
        }"#;
        let (directors, cast) = parse_tmdb_title_credits(body).unwrap();
        assert_eq!(directors.len(), 1);
        assert_eq!(directors[0].name, "Christopher Nolan");
        assert_eq!(cast.len(), 2);
        assert_eq!(cast[0].name, "Leonardo DiCaprio");
        assert_eq!(cast[0].character, "Dom Cobb");
        assert_eq!(cast[0].tmdb_id, "6193");
    }

    #[test]
    fn parse_tmdb_title_images_prefers_backdrops_then_posters() {
        let images = parse_tmdb_title_images(
            r#"{
                "backdrops": [{"file_path":"/backdrop.jpg"}],
                "posters": [{"file_path":"/poster.jpg"}]
            }"#,
        );
        assert_eq!(images.len(), 2);
        assert!(images[0].ends_with("/w780/backdrop.jpg"));
        assert!(images[1].ends_with("/w780/poster.jpg"));
    }

    #[test]
    fn ui_filmography_builds_scrollable_rows() {
        let person = PersonFilmography {
            name: "Actor".to_string(),
            department: "Acting".to_string(),
            biography: "Biography".to_string(),
            cast: vec![
                FilmEntry {
                    title: "Older Movie".to_string(),
                    year: "1998".to_string(),
                    role: "Lead".to_string(),
                    rating: 7.0,
                    tmdb_id: "1".to_string(),
                    media_type: "movie".to_string(),
                },
                FilmEntry {
                    title: "Movie".to_string(),
                    year: "2024".to_string(),
                    role: "Lead".to_string(),
                    rating: 7.5,
                    tmdb_id: "2".to_string(),
                    media_type: "movie".to_string(),
                },
            ],
            directed: vec![FilmEntry {
                title: "Directed Movie".to_string(),
                year: "2015".to_string(),
                role: "Directed".to_string(),
                rating: 8.0,
                tmdb_id: "3".to_string(),
                media_type: "movie".to_string(),
            }],
            images: Vec::new(),
        };
        let rows = ui_filmography(&person);
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0].title, "Movie (2024)");
        assert_eq!(rows[0].tmdb_id, "2");
        assert_eq!(rows[0].media_type, "movie");
        assert_eq!(rows[1].title, "Directed Movie (2015)");
        assert_eq!(rows[2].title, "Older Movie (1998)");
        assert_eq!(rows[0].detail, "Lead · Acting · 7.5");
    }

    #[test]
    fn worker_slots_bound_concurrent_background_jobs() {
        let slots = Arc::new(WorkerSlots::new(1));
        let permit = slots.acquire();
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let slots_for_thread = slots.clone();
        let worker = std::thread::spawn(move || {
            let _permit = slots_for_thread.acquire();
            started_tx.send(()).unwrap();
        });
        assert!(started_rx.try_recv().is_err());
        drop(permit);
        started_rx.recv().unwrap();
        worker.join().unwrap();
    }

    #[test]
    fn generation_guard_detects_superseded_requests() {
        let generation = AtomicU64::new(2);
        assert!(request_is_current(&generation, 2));
        assert!(!request_is_current(&generation, 1));
        generation.fetch_add(1, Ordering::SeqCst);
        assert!(!request_is_current(&generation, 2));
    }

    #[test]
    fn cache_write_publishes_complete_file_atomically() {
        let dir = std::env::temp_dir().join(format!("movie-grader-test-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("image.jpg");
        write_cache_atomically(&path, b"complete-image").unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"complete-image");
        assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 1);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn bounded_cache_refreshes_access_order() {
        let mut cache = BoundedCache::new(2);
        cache.insert("one", 1);
        cache.insert("two", 2);
        assert_eq!(cache.get_cloned(&"one"), Some(1));
        cache.insert("three", 3);
        assert_eq!(cache.get_cloned(&"one"), Some(1));
        assert_eq!(cache.get_cloned(&"two"), None);
        assert_eq!(cache.get_cloned(&"three"), Some(3));
    }

    #[test]
    fn top_list_query_uses_popularity_for_popular_lists() {
        let popular = imdb_top_list_query(true);
        assert!(popular.contains("sortBy:POPULARITY,sortOrder:ASC"));
        assert!(!popular.contains("aggregateRatingRange"));

        let ranked = imdb_top_list_query(false);
        assert!(ranked.contains("sortBy:USER_RATING,sortOrder:DESC"));
        assert!(ranked.contains("aggregateRatingRange"));
    }

    #[test]
    fn filter_by_mode_splits_movie_vs_tv() {
        let items = vec![
            SuggestItem {
                id: "tt1".to_string(),
                title: "tt1".to_string(),
                year: String::new(),
                actors: String::new(),
                media_type: "movie".to_string(),
            },
            SuggestItem {
                id: "tt2".to_string(),
                title: "tt2".to_string(),
                year: String::new(),
                actors: String::new(),
                media_type: "tvSeries".to_string(),
            },
            SuggestItem {
                id: "tt3".to_string(),
                title: "tt3".to_string(),
                year: String::new(),
                actors: String::new(),
                media_type: "tvMiniSeries".to_string(),
            },
        ];
        // Movie mode keeps only movies.
        let movies = filter_by_mode(&items, "movie");
        assert_eq!(movies.len(), 1);
        assert_eq!(movies[0].id, "tt1");
        // TV mode keeps both series kinds.
        let tv = filter_by_mode(&items, "tv");
        assert_eq!(tv.len(), 2);
        assert!(
            tv.iter()
                .all(|i| i.media_type == "tvSeries" || i.media_type == "tvMiniSeries")
        );
        // Unknown mode returns everything.
        assert_eq!(filter_by_mode(&items, "banana").len(), 3);
    }

    #[test]
    fn format_filmography_lists_cast_then_directing() {
        let f = PersonFilmography {
            name: "Christopher Nolan".to_string(),
            department: "Directing".to_string(),
            biography: String::new(),
            cast: vec![FilmEntry {
                title: "Oppenheimer".to_string(),
                year: "2023".to_string(),
                role: "Voice".to_string(),
                rating: 8.1,
                tmdb_id: "4".to_string(),
                media_type: "movie".to_string(),
            }],
            directed: vec![FilmEntry {
                title: "Inception".to_string(),
                year: "2010".to_string(),
                role: "Directed".to_string(),
                rating: 8.8,
                tmdb_id: "5".to_string(),
                media_type: "movie".to_string(),
            }],
            images: Vec::new(),
        };
        let out = format_filmography(&f);
        assert!(out.contains("Christopher Nolan — Directing"));
        assert!(out.contains("Oppenheimer (2023) as Voice — 8.1"));
        assert!(out.contains("Directing:"));
        assert!(out.contains("Inception (2010) — Directed — 8.8"));
    }
}
