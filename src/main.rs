use slint::{ComponentHandle, ModelRc, SharedString, VecModel};
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

slint::include_modules!();

const UA: &str = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36";

fn agent() -> ureq::Agent {
    ureq::AgentBuilder::new()
        .timeout(Duration::from_secs(25))
        .user_agent(UA)
        .build()
}

fn get(url: &str) -> Result<String, String> {
    let resp = agent()
        .get(url)
        .set("Accept-Language", "en-US,en;q=0.9")
        .set("Accept", "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8")
        .call()
        .map_err(|e| e.to_string())?;
    resp.into_string().map_err(|e| e.to_string())
}

// ---------- IMDb ----------

#[derive(Clone)]
struct SuggestItem {
    id: String,
    title: String,
    year: String,
    actors: String,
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
        // Only feature films
        if item["qid"].as_str() != Some("movie") {
            continue;
        }
        out.push(SuggestItem {
            id: item["id"].as_str().unwrap_or("").to_string(),
            title: item["l"].as_str().unwrap_or("").to_string(),
            year: item["y"].as_i64().map(|y| y.to_string()).unwrap_or_default(),
            actors: item["s"].as_str().unwrap_or("").to_string(),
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
    let v: serde_json::Value = resp
        .into_json()
        .map_err(|e| format!("IMDb GraphQL parse: {e}"))?;
    let rating = v["data"]["title"]["ratingsSummary"]["aggregateRating"]
        .as_f64()
        .ok_or("no IMDb rating")?;
    let votes = v["data"]["title"]["ratingsSummary"]["voteCount"]
        .as_i64()
        .unwrap_or(0);
    Ok((rating, votes))
}

// ---------- Rotten Tomatoes ----------

fn rt_resolve(query: &str, year: &str) -> Result<Option<String>, String> {
    let url = format!(
        "https://www.rottentomatoes.com/search?search={}",
        urlencoding(query)
    );
    let body = get(&url)?;
    // Title links in order
    let link_re = regex::Regex::new(
        r#"<a href="(https://www\.rottentomatoes\.com/m/[^"]+)"[^>]*slot="title""#,
    )
    .map_err(|e| e.to_string())?;
    let links: Vec<String> = link_re
        .captures_iter(&body)
        .filter_map(|c| c.get(1).map(|m| m.as_str().to_string()))
        .collect();
    if links.is_empty() {
        return Ok(None);
    }
    // Row attributes in order (release-year, tomatometer-score)
    let row_re =
        regex::Regex::new(r#"<search-page-media-row([^>]*)>"#).map_err(|e| e.to_string())?;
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
        for (i, attrs) in rows.iter().enumerate() {
            if attr_year(attrs) == year {
                if let Some(link) = links.get(i) {
                    return Ok(Some(link.clone()));
                }
            }
        }
    }
    Ok(links.first().cloned())
}

fn re_attrs(attrs: &str) -> Vec<(String, String)> {
    let re = regex::Regex::new(r#"([a-z-]+)="([^"]*)""#).unwrap();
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

fn mc_resolve(query: &str, year: &str) -> Result<Option<String>, String> {
    let url = format!("https://www.metacritic.com/search/{}/", urlencoding(query));
    let body = get(&url)?;
    eprintln!("[mc-debug] url={url} body_len={} has_search_item={} has_movie_href={} has_main={}",
        body.len(), body.contains("search-item"), body.contains("/movie/"), body.contains("</main>"));
    eprintln!("[mc-debug] first200: {:?}", &body.chars().take(200).collect::<String>());
    eprintln!("[mc-debug] exact 'href=\"/movie/' present: {}", body.contains("href=\"/movie/"));
    if let Some(pos) = body.find("movie") {
        let start = pos.saturating_sub(60);
        let end = (pos + 80).min(body.len());
        eprintln!("[mc-debug] first 'movie' context: {:?}", body.get(start..end).unwrap_or(""));
    }
    let n_blocks = body.matches("<div class=\"search-item\"").count();
    eprintln!("[mc-debug] raw search-item count: {n_blocks}");
    let item_re = regex::Regex::new(r#"(?s)<div class="search-item"(.*?)(?=<div class="search-item"|</main>)"#)
        .map_err(|e| e.to_string())?;
    let href_re = regex::Regex::new(r#"href="(/movie/[^"]+)""#).map_err(|e| e.to_string())?;
    let mut block_i = 0;
    for block in item_re.captures_iter(&body).filter_map(|c| c.get(1)) {
        let text = block.as_str();
        let href = match href_re.captures(text).and_then(|c| c.get(1)) {
            Some(m) => m.as_str().to_string(),
            None => continue, // not a movie
        };
        let year_ok = year.is_empty() || text.contains(year);
        eprintln!("[mc-block {block_i}] href={href} year_ok={year_ok}");
        block_i += 1;
        if !year_ok {
            continue;
        }
        return Ok(Some(format!("https://www.metacritic.com{href}")));
    }
    eprintln!("[mc-debug] loop finished, {} blocks had movie hrefs", block_i);
    // Fallback: first movie link regardless of year
    if let Some(m) = href_re.captures(&body).and_then(|c| c.get(1)) {
        return Ok(Some(format!("https://www.metacritic.com{}", m.as_str())));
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
    let re = regex::Regex::new(r"Metascore (\d+) \(([^)]+)\) based on (\d+) critic reviews")
        .map_err(|e| e.to_string())?;
    let caps = match re.captures(&body) {
        Some(c) => c,
        None => {
            eprintln!("[mc-scores-debug] url={page_url} body_len={} NO MATCH", body.len());
            // Show context around any 'Metascore' occurrence.
            if let Some(pos) = body.find("Metascore") {
                let start = pos.saturating_sub(50);
                let end = (pos + 150).min(body.len());
                eprintln!("[mc-scores-debug] context: {:?}", body.get(start..end).unwrap_or(""));
            } else {
                eprintln!("[mc-scores-debug] no 'Metascore' substring at all");
            }
            return Err("no Metascore found".to_string());
        }
    };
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
    let title_re = regex::Regex::new(r"(?s)<title>(.*?)</title>").ok()?;
    let title = title_re.captures(body)?.get(1)?.as_str();
    let year_re = regex::Regex::new(r"\((\d{4})\)").ok()?;
    year_re.captures(title)?.get(1).map(|m| m.as_str().to_string())
}

// Extract the first JSON-LD object with @type == "Movie" from a page.
fn jsonld_movie(body: &str) -> Option<serde_json::Value> {
    let re =
        regex::Regex::new(r#"(?s)<script type="application/ld\+json">(.*?)</script>"#).ok()?;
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

fn lb_resolve(query: &str, year: &str) -> Result<Option<String>, String> {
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
        let Some(movie) = jsonld_movie(&body) else { continue };
        let name = movie["name"].as_str().unwrap_or("");
        if !names_match(query, name) {
            continue;
        }
        // Year guard: reject a same-name remake when we know the year.
        if !year.is_empty() {
            if let Some(py) = page_year(&body) {
                if py != year {
                    continue;
                }
            }
        }
        return Ok(Some(url));
    }
    Ok(None)
}

struct LbScores {
    rating: f64,
    best: f64,
    rating_count: i64,
}

fn lb_scores(page_url: &str) -> Result<LbScores, String> {
    let body = get(page_url)?;
    let movie = jsonld_movie(&body).ok_or("no Letterboxd Movie JSON-LD")?;
    let ar = &movie["aggregateRating"];
    Ok(LbScores {
        rating: ar["ratingValue"].as_f64().unwrap_or(0.0),
        best: ar["bestRating"].as_f64().unwrap_or(5.0),
        rating_count: ar["ratingCount"].as_i64().unwrap_or(0),
    })
}

// ---------- App wiring ----------

fn fmt_votes(n: i64) -> String {
    // Manual thousands grouping (Rust format strings don't support ',')
    let s = n.to_string();
    let bytes: Vec<u8> = s.as_bytes().to_vec();
    let mut out = String::with_capacity(s.len() + s.len() / 3);
    for (i, b) in bytes.iter().enumerate() {
        if i > 0 && (bytes.len() - i) % 3 == 0 {
            out.push(',');
        }
        out.push(*b as char);
    }
    out
}

// Fetch all four sources for one movie. Used by the pick-worker and by the
// --full-test debug flag, so both exercise identical logic.
struct AllScores {
    imdb_score: String,
    imdb_detail: String,
    rt_score: String,
    rt_detail: String,
    mc_score: String,
    mc_detail: String,
    lb_score: String,
    lb_detail: String,
}

fn fetch_all_scores(title: &str, year: &str, tt_id: &str) -> AllScores {
    // IMDb rating
    let (imdb_score, imdb_detail) = match imdb_rating(tt_id) {
        Ok((r, v)) => (format!("{r:.1}/10"), fmt_votes(v)),
        Err(e) => ("-".to_string(), format!("IMDb: {e}")),
    };

    // Rotten Tomatoes
    let (rt_score, rt_detail) = match rt_resolve(title, year)
        .ok()
        .flatten()
        .and_then(|url| rt_scores(&url).ok())
    {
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
    };

    // Metacritic
    let (mc_score, mc_detail) = match mc_resolve(title, year)
        .ok()
        .flatten()
        .and_then(|url| mc_scores(&url).ok())
    {
        Some(s) => (
            format!("{}/100", s.metascore),
            format!("{} | {} reviews", s.quality, s.review_count),
        ),
        None => ("-".to_string(), "Metacritic: not found".to_string()),
    };

    // Letterboxd
    let (lb_score, lb_detail) = match lb_resolve(title, year)
        .ok()
        .flatten()
        .and_then(|url| lb_scores(&url).ok())
    {
        Some(s) => (
            format!("{:.1}/{}", s.rating, s.best),
            format!("{} ratings", fmt_votes(s.rating_count)),
        ),
        None => ("-".to_string(), "Letterboxd: not found".to_string()),
    };

    AllScores {
        imdb_score,
        imdb_detail,
        rt_score,
        rt_detail,
        mc_score,
        mc_detail,
        lb_score,
        lb_detail,
    }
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
            Ok(Some(url)) => {
                println!("resolved: {url}");
                match lb_scores(&url) {
                    Ok(s) => println!(
                        "rating: {:.2}/{} ({} ratings)",
                        s.rating,
                        s.best,
                        s.rating_count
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
        let candidates = imdb_suggest(query)?;
        if candidates.is_empty() {
            println!("no IMDb candidates for {query:?}");
            return Ok(());
        }
        println!("IMDb candidates for {query:?}:");
        for (i, c) in candidates.iter().take(5).enumerate() {
            println!("  [{i}] {} ({}) {}", c.title, c.year, c.id);
        }
        let pick = &candidates[0];
        println!("\nPicking {} ({}) [{}]", pick.title, pick.year, pick.id);
        let s = fetch_all_scores(&pick.title, &pick.year, &pick.id);
        println!("  IMDb:        {:<10} {}", s.imdb_score, s.imdb_detail);
        println!("  RT:          {:<10} {}", s.rt_score, s.rt_detail);
        println!("  Metacritic:  {:<10} {}", s.mc_score, s.mc_detail);
        println!("  Letterboxd:  {:<10} {}", s.lb_score, s.lb_detail);
        return Ok(());
    }

    let ui = AppWindow::new()?;
    ui.set_candidates(ModelRc::from(Rc::new(VecModel::from(Vec::<Candidate>::new()))));

    // Shared candidate metadata for pick-candidate lookups
    let suggest_cache: Arc<Mutex<Vec<SuggestItem>>> = Arc::new(Mutex::new(Vec::new()));

    {
        let ui_weak = ui.as_weak();
        let suggest_cache = suggest_cache.clone();
        ui.on_search(move |query| {
            let query = query.to_string();
            if query.trim().is_empty() {
                return;
            }
            let ui = ui_weak.clone();
            let suggest_cache = suggest_cache.clone();
            ui.upgrade().expect("AppWindow gone").set_loading(true);
            std::thread::spawn(move || {
                let result = imdb_suggest(&query);
                let _ = slint::invoke_from_event_loop(move || {
                    let ui = ui.upgrade().expect("AppWindow gone");
                    match result {
                        Ok(items) => {
                            let candidates: Vec<Candidate> = items
                                .iter()
                                .map(|it| Candidate {
                                    id: SharedString::from(it.id.clone()),
                                    title: SharedString::from(it.title.clone()),
                                    year: SharedString::from(it.year.clone()),
                                    actors: SharedString::from(it.actors.clone()),
                                })
                                .collect();
                            ui.set_status_text(SharedString::from(&format!(
                                "{} match(es) found — pick one",
                                candidates.len()
                            )));
                            ui.set_candidates(ModelRc::from(Rc::new(VecModel::from(candidates))));
                            *suggest_cache.lock().unwrap() = items;
                            ui.set_selected_index(-1);
                            ui.set_loading(false);
                        }
                        Err(e) => {
                            ui.set_status_text(SharedString::from(&format!("Search failed: {e}")));
                            ui.set_loading(false);
                        }
                    }
                });
            });
        });
    }

    {
        let ui_weak = ui.as_weak();
        let suggest_cache = suggest_cache.clone();
        ui.on_pick_candidate(move |index| {
            let index = index as usize;
            let item = suggest_cache.lock().unwrap().get(index).cloned();
            let Some(item) = item else { return };
            // Upgrade the Weak for the immediate UI updates (runs on the event loop);
            // capturing the strong `ui` here would move it and break ui.run() below.
            let ui = ui_weak.upgrade().expect("AppWindow gone");
            ui.set_selected_index(index as i32);
            ui.set_movie_title(SharedString::from(item.title.clone()));
            ui.set_movie_year(SharedString::from(item.year.clone()));
            ui.set_loading(true);
            ui.set_status_text(SharedString::from("Fetching ratings..."));
            // Clear old scores
            ui.set_imdb_score("-".into());
            ui.set_imdb_detail(SharedString::from(""));
            ui.set_rt_score("-".into());
            ui.set_rt_detail(SharedString::from(""));
            ui.set_mc_score("-".into());
            ui.set_mc_detail(SharedString::from(""));
            ui.set_lb_score("-".into());
            ui.set_lb_detail(SharedString::from(""));

            let ui = ui_weak.clone();
            std::thread::spawn(move || {
                let title = item.title.clone();
                let year = item.year.clone();
                let tt_id = item.id.clone();
                let s = fetch_all_scores(&title, &year, &tt_id);

                let _ = slint::invoke_from_event_loop(move || {
                    let ui = ui.upgrade().expect("AppWindow gone");
                    ui.set_imdb_score(SharedString::from(s.imdb_score));
                    ui.set_imdb_detail(SharedString::from(s.imdb_detail));
                    ui.set_rt_score(SharedString::from(s.rt_score));
                    ui.set_rt_detail(SharedString::from(s.rt_detail));
                    ui.set_mc_score(SharedString::from(s.mc_score));
                    ui.set_mc_detail(SharedString::from(s.mc_detail));
                    ui.set_lb_score(SharedString::from(s.lb_score));
                    ui.set_lb_detail(SharedString::from(s.lb_detail));
                    ui.set_loading(false);
                    ui.set_status_text(SharedString::from("Done"));
                });
            });
        });
    }

    ui.run()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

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
        let body = "<title>&lrm;Inception (2010) directed by Christopher Nolan &bull; Letterboxd</title>";
        assert_eq!(page_year(body).as_deref(), Some("2010"));
        let no_year = "<title>Some Film directed by Someone &bull; Letterboxd</title>";
        assert_eq!(page_year(no_year), None);
    }
}