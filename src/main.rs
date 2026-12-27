use slint::{ComponentHandle, Model as _, ModelRc, SharedString, VecModel};
use std::collections::{HashMap, HashSet, VecDeque, hash_map::DefaultHasher};
use std::hash::{Hash, Hasher};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock, mpsc};
use std::time::{Duration, SystemTime};

slint::include_modules!();

const UA: &str = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0 Safari/537.36";
const MAX_TEXT_RESPONSE: u64 = 8 * 1024 * 1024;
const MAX_IMAGE_RESPONSE: u64 = 12 * 1024 * 1024;
const SEARCH_CACHE_LIMIT: usize = 30;
const PERSON_CACHE_LIMIT: usize = 100;
const TOPIC_CACHE_LIMIT: usize = 40;
const HISTORY_LIMIT: usize = 30;

static HTTP_AGENT: OnceLock<ureq::Agent> = OnceLock::new();
static WORKER_QUEUE: OnceLock<mpsc::SyncSender<QueuedJob>> = OnceLock::new();
static PERSISTENCE_QUEUE: OnceLock<PersistenceQueue> = OnceLock::new();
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
static IMAGE_DECODE_LOCK: Mutex<()> = Mutex::new(());
static TMDB_CREDENTIAL_CACHE: OnceLock<Mutex<CredentialSlot>> = OnceLock::new();
static IN_FLIGHT_SEARCHES: OnceLock<Mutex<HashMap<String, u64>>> = OnceLock::new();
static IN_FLIGHT_IMAGES: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();

fn in_flight_searches() -> &'static Mutex<HashMap<String, u64>> {
    IN_FLIGHT_SEARCHES.get_or_init(Default::default)
}

fn in_flight_images() -> &'static Mutex<HashSet<String>> {
    IN_FLIGHT_IMAGES.get_or_init(Default::default)
}

/// Single-flight guard: removes its key when dropped, no matter whether the
/// owning job completed, was dequeued stale, or was discarded because the
/// work queue was full.
struct InFlightGuard {
    set: &'static Mutex<HashSet<String>>,
    key: String,
}

impl InFlightGuard {
    /// Returns `None` when `key` is already in flight (duplicate suppressed).
    fn acquire(set: &'static Mutex<HashSet<String>>, key: &str) -> Option<Self> {
        let mut in_flight = set.lock().unwrap();
        if in_flight.contains(key) {
            return None;
        }
        in_flight.insert(key.to_string());
        Some(Self {
            set,
            key: key.to_string(),
        })
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.set.lock().unwrap().remove(&self.key);
    }
}

/// Generation-aware single-flight guard for searches. The in-flight map
/// stores, per key, the submission token (the generation that submission
/// will use). A duplicate submit is suppressed only while the holder is
/// still the latest submission, so an A -> B -> A sequence lets the newest
/// A through instead of silently dropping it behind A's stale job.
struct SearchInFlightGuard {
    key: String,
    token: u64,
}

impl SearchInFlightGuard {
    /// Returns `None` when `key` is in flight for the current generation
    /// (duplicate submit suppressed). Otherwise claims the key and returns
    /// the guard together with the generation allocated for the submission:
    /// the `fetch_add` happens here so the stored token always equals the
    /// generation the job runs under, even if a credential worker bumps the
    /// counter concurrently.
    fn acquire(key: &str, request_generation: &AtomicU64) -> Option<(Self, u64)> {
        let mut in_flight = in_flight_searches().lock().unwrap();
        let current = request_generation.load(Ordering::SeqCst);
        if in_flight.get(key) == Some(&current) {
            return None;
        }
        let token = request_generation.fetch_add(1, Ordering::SeqCst) + 1;
        in_flight.insert(key.to_string(), token);
        Some((
            Self {
                key: key.to_string(),
                token,
            },
            token,
        ))
    }
}

impl Drop for SearchInFlightGuard {
    fn drop(&mut self) {
        let mut in_flight = in_flight_searches().lock().unwrap();
        // Only remove the key while it still belongs to this guard: a newer
        // submission may have claimed it in the meantime.
        if in_flight.get(&self.key) == Some(&self.token) {
            in_flight.remove(&self.key);
        }
    }
}

struct QueuedJob {
    generation: Option<(Arc<AtomicU64>, u64)>,
    run: Box<dyn FnOnce() + Send>,
}

fn enqueue_worker_job<F>(
    sender: &mpsc::SyncSender<QueuedJob>,
    generation: Option<(Arc<AtomicU64>, u64)>,
    run: F,
) -> bool
where
    F: FnOnce() + Send + 'static,
{
    sender
        .try_send(QueuedJob {
            generation,
            run: Box::new(run),
        })
        .is_ok()
}

// Cancellation model: generation counters are checked when a queued job is
// dequeued (superseded jobs are dropped without running) and at phase
// boundaries inside long-running jobs. A job already blocked inside a
// synchronous HTTP call cannot be interrupted mid-request; it observes the
// superseded generation at its next check. The bounded pool plus
// dequeue-time discard keeps stale work from piling up ahead of fresh
// requests.
fn spawn_worker_job<F>(generation: Option<(Arc<AtomicU64>, u64)>, run: F) -> bool
where
    F: FnOnce() + Send + 'static,
{
    let sender = WORKER_QUEUE.get_or_init(|| {
        let (sender, receiver) = mpsc::sync_channel::<QueuedJob>(32);
        let receiver = Arc::new(Mutex::new(receiver));
        for index in 0..4 {
            let receiver = receiver.clone();
            let _ = std::thread::Builder::new()
                .name(format!("movie-grader-worker-{index}"))
                .spawn(move || {
                    loop {
                        let job = receiver.lock().unwrap().recv();
                        let Ok(job) = job else { break };
                        if job
                            .generation
                            .as_ref()
                            .is_some_and(|(generation, expected)| {
                                !request_is_current(generation, *expected)
                            })
                        {
                            continue;
                        }
                        (job.run)();
                    }
                });
        }
        sender
    });
    enqueue_worker_job(sender, generation, run)
}

fn report_worker_queue_full(
    ui: &slint::Weak<AppWindow>,
    generation: &Arc<AtomicU64>,
    expected: u64,
    message: &str,
) {
    if !request_is_current(generation, expected) {
        return;
    }
    if let Some(window) = ui.upgrade() {
        window.set_loading(false);
        window.set_status_text(SharedString::from(message));
    }
}

type PersistenceJob = Box<dyn FnOnce() -> Result<(), String> + Send>;

enum PersistenceMessage {
    Run(PersistenceJob),
    Flush(mpsc::SyncSender<()>),
}

struct PersistenceQueue {
    sender: mpsc::SyncSender<PersistenceMessage>,
    failures: Arc<Mutex<Vec<String>>>,
}

impl PersistenceQueue {
    fn new(capacity: usize) -> Self {
        let (sender, receiver) = mpsc::sync_channel::<PersistenceMessage>(capacity);
        let failures = Arc::new(Mutex::new(Vec::<String>::new()));
        let worker_failures = failures.clone();
        let _ = std::thread::Builder::new()
            .name("movie-grader-persistence".to_string())
            .spawn(move || {
                while let Ok(message) = receiver.recv() {
                    match message {
                        PersistenceMessage::Run(run) => {
                            let result =
                                std::panic::catch_unwind(std::panic::AssertUnwindSafe(run));
                            let error = match result {
                                Ok(Ok(())) => None,
                                Ok(Err(error)) => Some(error),
                                Err(_) => Some("persistence worker panicked".to_string()),
                            };
                            if let Some(error) = error {
                                eprintln!("error: {error}");
                                record_persistence_failure(&worker_failures, error);
                            }
                        }
                        PersistenceMessage::Flush(complete) => {
                            let _ = complete.send(());
                        }
                    }
                }
            });
        Self { sender, failures }
    }

    fn enqueue<F>(&self, run: F) -> Result<(), String>
    where
        F: FnOnce() -> Result<(), String> + Send + 'static,
    {
        match self.sender.try_send(PersistenceMessage::Run(Box::new(run))) {
            Ok(()) => Ok(()),
            Err(mpsc::TrySendError::Full(_)) => {
                let error = "persistence queue is full; the change was not saved".to_string();
                record_persistence_failure(&self.failures, error.clone());
                Err(error)
            }
            Err(mpsc::TrySendError::Disconnected(_)) => {
                let error =
                    "persistence worker is unavailable; the change was not saved".to_string();
                record_persistence_failure(&self.failures, error.clone());
                Err(error)
            }
        }
    }

    fn flush(&self, timeout: Duration) -> Result<(), String> {
        let (complete_tx, complete_rx) = mpsc::sync_channel(0);
        let deadline = std::time::Instant::now() + timeout;
        let mut message = PersistenceMessage::Flush(complete_tx);
        loop {
            match self.sender.try_send(message) {
                Ok(()) => break,
                Err(mpsc::TrySendError::Disconnected(_)) => {
                    return Err("persistence shutdown worker is unavailable".to_string());
                }
                Err(mpsc::TrySendError::Full(returned)) => {
                    if std::time::Instant::now() >= deadline {
                        return Err("persistence shutdown queue did not drain in time".to_string());
                    }
                    message = returned;
                    std::thread::sleep(Duration::from_millis(5));
                }
            }
        }
        complete_rx
            .recv_timeout(timeout)
            .map_err(|error| format!("persistence shutdown worker did not finish: {error}"))?;
        let mut failures = self.failures.lock().unwrap_or_else(|e| e.into_inner());
        if failures.is_empty() {
            Ok(())
        } else {
            Err(format!(
                "persistence failures: {}",
                std::mem::take(&mut *failures).join("; ")
            ))
        }
    }
}

fn record_persistence_failure(failures: &Arc<Mutex<Vec<String>>>, error: String) {
    let mut failures = failures.lock().unwrap_or_else(|e| e.into_inner());
    failures.push(error);
    if failures.len() > 16 {
        let discard = failures.len() - 16;
        failures.drain(..discard);
    }
}

fn spawn_persistence_job<F>(run: F) -> Result<(), String>
where
    F: FnOnce() -> Result<(), String> + Send + 'static,
{
    PERSISTENCE_QUEUE
        .get_or_init(|| PersistenceQueue::new(16))
        .enqueue(run)
}

fn invoke_event_loop_or_report<F>(description: &str, callback: F)
where
    F: FnOnce() + Send + 'static,
{
    if let Err(error) = slint::invoke_from_event_loop(callback) {
        eprintln!("warning: {description} could not reach the UI event loop: {error}");
    }
}

fn spawn_persistence_job_visible<F>(ui: &slint::Weak<AppWindow>, description: &str, run: F) -> bool
where
    F: FnOnce() -> Result<(), String> + Send + 'static,
{
    match spawn_persistence_job(run) {
        Ok(()) => true,
        Err(error) => {
            let error = format!("{description}: {error}");
            eprintln!("error: {error}");
            if let Some(window) = ui.upgrade() {
                window.set_status_text(SharedString::from(error));
            }
            false
        }
    }
}

fn dispatch_persistence_completion<F>(
    description: &str,
    operation_error: Option<String>,
    callback: F,
) -> Result<(), String>
where
    F: FnOnce() + 'static + Send,
{
    let result = slint::invoke_from_event_loop(callback);
    match (result, operation_error) {
        (Err(error), Some(operation_error)) => Err(format!(
            "{description} completion could not be dispatched ({error}); original error: {operation_error}"
        )),
        (Err(error), None) => Err(format!(
            "{description} completion could not be dispatched: {error}"
        )),
        (Ok(()), Some(operation_error)) => Err(format!("{description} failed: {operation_error}")),
        (Ok(()), None) => Ok(()),
    }
}

fn flush_persistence_jobs() -> Result<(), String> {
    let Some(queue) = PERSISTENCE_QUEUE.get() else {
        return Ok(());
    };
    queue.flush(Duration::from_secs(5))
}

fn agent() -> ureq::Agent {
    HTTP_AGENT
        .get_or_init(|| {
            ureq::AgentBuilder::new()
                .timeout(Duration::from_secs(25))
                // Redirects are followed manually by get_validated /
                // post_json_validated, which only allow targets that stay on
                // HTTPS inside the app's known source domains. This closes
                // the SSRF/downgrade boundary where a compromised endpoint
                // could bounce the client to localhost, private addresses,
                // or cleartext HTTP.
                .redirects(0)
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

// Redirect policy: the shared agent disables automatic redirect following
// (redirects(0)); 3xx responses are followed here only when the target stays
// on HTTPS and inside one of the app's known source domains.
const MAX_MANUAL_REDIRECTS: usize = 5;
const REDIRECT_ALLOWED_DOMAINS: &[&str] = &[
    "imdb.com",
    "rottentomatoes.com",
    "metacritic.com",
    "letterboxd.com",
    "themoviedb.org",
    "tmdb.org",
];

const IMDB_GRAPHQL_URL: &str = "https://caching.graphql.imdb.com/";
const IMDB_GRAPHQL_HEADERS: [(&str, &str); 7] = [
    ("content-type", "application/json"),
    ("accept", "application/graphql+json, application/json"),
    ("origin", "https://www.imdb.com"),
    ("referer", "https://www.imdb.com/"),
    ("x-imdb-client-name", "imdb-web-next"),
    ("x-imdb-user-language", "en-US"),
    ("x-imdb-user-country", "US"),
];

fn url_host_authority(url: &str) -> Option<String> {
    let rest = url.strip_prefix("https://")?;
    let authority = rest
        .split(['/', '?', '#'])
        .next()
        .filter(|value| !value.is_empty())?;
    if authority.contains('@') || authority.contains(':') {
        return None;
    }
    Some(authority.to_string())
}

fn redirect_target_allowed(target: &str) -> bool {
    let Some(authority) = url_host_authority(target) else {
        return false;
    };
    let host = authority.to_ascii_lowercase();
    REDIRECT_ALLOWED_DOMAINS
        .iter()
        .any(|domain| host == *domain || host.ends_with(&format!(".{domain}")))
}

fn join_validated_redirect(current: &str, location: &str) -> Option<String> {
    let location = location.trim();
    let candidate = if location.starts_with("https://") {
        location.to_string()
    } else if let Some(rest) = location.strip_prefix("//") {
        format!("https://{rest}")
    } else if location.starts_with('/') {
        format!("https://{}{location}", url_host_authority(current)?)
    } else {
        // Bare relative redirects are not expected from these APIs; fail closed.
        return None;
    };
    redirect_target_allowed(&candidate).then_some(candidate)
}

fn refused_redirect(current: &str) -> String {
    format!("refused redirect to a disallowed target from {current}")
}

fn get_validated(
    url: &str,
    headers: &[(&str, &str)],
    sensitive: &[&str],
) -> Result<ureq::Response, String> {
    let original_host = url_host_authority(url).map(|host| host.to_ascii_lowercase());
    let mut current = url.to_string();
    for _ in 0..=MAX_MANUAL_REDIRECTS {
        // Sensitive headers are never replayed to a different host than the
        // one the request started at: a redirect from the TMDB API to any
        // other allowlisted origin must not carry the bearer credential.
        let cross_origin = match (
            original_host.as_deref(),
            url_host_authority(&current).as_deref(),
        ) {
            (Some(original), Some(host)) => !host.eq_ignore_ascii_case(original),
            _ => true,
        };
        let mut request = agent().get(&current);
        for (name, value) in headers {
            if cross_origin
                && sensitive
                    .iter()
                    .any(|entry| entry.eq_ignore_ascii_case(name))
            {
                continue;
            }
            request = request.set(name, value);
        }
        let response = request.call().map_err(|e| e.to_string())?;
        if !(300..400).contains(&response.status()) {
            return Ok(response);
        }
        let Some(location) = response.header("location") else {
            return Ok(response);
        };
        current = join_validated_redirect(&current, location)
            .ok_or_else(|| refused_redirect(&current))?;
    }
    Err(format!(
        "refused redirect chain longer than {MAX_MANUAL_REDIRECTS} hops"
    ))
}

fn post_json_validated(
    url: &str,
    payload: &serde_json::Value,
    headers: &[(&str, &str)],
) -> Result<ureq::Response, String> {
    let mut current = url.to_string();
    for _ in 0..=MAX_MANUAL_REDIRECTS {
        let mut request = agent().post(&current);
        for (name, value) in headers {
            request = request.set(name, value);
        }
        let response = request.send_json(payload).map_err(|e| e.to_string())?;
        let status = response.status();
        if !(300..400).contains(&status) {
            return Ok(response);
        }
        // A request with a body can only be replayed verbatim on 307/308;
        // 301/302/303 would silently turn the POST into a GET.
        if !matches!(status, 307 | 308) {
            return Err(format!(
                "refused {status} redirect for a body request from {current}"
            ));
        }
        let Some(location) = response.header("location") else {
            return Ok(response);
        };
        current = join_validated_redirect(&current, location)
            .ok_or_else(|| refused_redirect(&current))?;
    }
    Err(format!(
        "refused redirect chain longer than {MAX_MANUAL_REDIRECTS} hops"
    ))
}

fn get(url: &str) -> Result<String, String> {
    let resp = get_validated(
        url,
        &[
            ("Accept-Language", "en-US,en;q=0.9"),
            (
                "Accept",
                "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            ),
        ],
        &[],
    )?;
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

#[derive(Debug)]
enum AtomicWriteError {
    Uncommitted(std::io::Error),
    CommittedDurability(std::io::Error),
}

impl AtomicWriteError {
    fn committed(&self) -> bool {
        matches!(self, Self::CommittedDurability(_))
    }

    fn into_io_error(self) -> std::io::Error {
        match self {
            Self::Uncommitted(error) | Self::CommittedDurability(error) => error,
        }
    }
}

#[cfg(unix)]
fn os_string_cstring(value: &std::ffi::OsStr) -> std::io::Result<std::ffi::CString> {
    use std::os::unix::ffi::OsStrExt;
    std::ffi::CString::new(value.as_bytes())
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::InvalidInput, "path contains NUL"))
}

#[cfg(unix)]
fn open_unix_directory(path: &Path) -> std::io::Result<std::fs::File> {
    use std::os::fd::FromRawFd;
    use std::os::unix::fs::OpenOptionsExt;
    use std::os::unix::io::AsRawFd;
    use std::path::Component;

    let anchor = if path.is_absolute() { "/" } else { "." };
    let mut current = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_CLOEXEC | libc::O_NOFOLLOW)
        .open(anchor)?;

    for component in path.components() {
        let name = match component {
            Component::RootDir | Component::CurDir => continue,
            Component::Normal(name) => name,
            Component::ParentDir | Component::Prefix(_) => {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "persistence path contains unsupported traversal",
                ));
            }
        };
        let name = os_string_cstring(name)?;
        let fd = unsafe {
            libc::openat(
                current.as_raw_fd(),
                name.as_ptr(),
                libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC | libc::O_NOFOLLOW,
            )
        };
        let fd = if fd >= 0 {
            fd
        } else {
            let error = std::io::Error::last_os_error();
            if error.kind() != std::io::ErrorKind::NotFound {
                return Err(error);
            }
            let created = unsafe { libc::mkdirat(current.as_raw_fd(), name.as_ptr(), 0o700) };
            if created != 0 {
                return Err(std::io::Error::last_os_error());
            }
            let fd = unsafe {
                libc::openat(
                    current.as_raw_fd(),
                    name.as_ptr(),
                    libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC | libc::O_NOFOLLOW,
                )
            };
            if fd < 0 {
                return Err(std::io::Error::last_os_error());
            }
            fd
        };
        current = unsafe { std::fs::File::from_raw_fd(fd) };
    }
    Ok(current)
}

#[cfg(unix)]
fn set_private_dir(path: &Path) -> std::io::Result<()> {
    use std::os::unix::io::AsRawFd;
    let directory = open_unix_directory(path)?;
    if unsafe { libc::fchmod(directory.as_raw_fd(), 0o700) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(())
}

#[cfg(windows)]
mod windows_paths {
    use super::*;
    use std::ffi::OsStr;
    use std::fs::File;
    use std::os::windows::ffi::OsStrExt;
    use std::os::windows::fs::MetadataExt;
    use std::os::windows::io::{AsRawHandle, FromRawHandle, OwnedHandle, RawHandle};
    use std::path::Component;

    const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0400;
    const FILE_CREATE: u32 = 0x0000_0002;
    const FILE_OPEN: u32 = 0x0000_0001;
    const FILE_OPEN_IF: u32 = 0x0000_0003;
    const FILE_DIRECTORY_FILE: u32 = 0x0000_0001;
    const FILE_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
    const FILE_SYNCHRONOUS_IO_NONALERT: u32 = 0x0000_0020;
    const OBJ_CASE_INSENSITIVE: u32 = 0x0000_0040;
    const DELETE: u32 = 0x0001_0000;
    const SYNCHRONIZE: u32 = 0x0010_0000;
    const FILE_LIST_DIRECTORY: u32 = 0x0000_0001;
    const FILE_ADD_SUBDIRECTORY: u32 = 0x0000_0004;
    const FILE_READ_DATA: u32 = 0x0000_0001;
    const FILE_WRITE_DATA: u32 = 0x0000_0002;
    const FILE_SHARE_ALL: u32 = 0x0000_0007;
    const FILE_RENAME_INFORMATION_CLASS: u32 = 10;
    const FILE_DISPOSITION_INFORMATION_CLASS: u32 = 13;

    #[repr(C)]
    struct UnicodeString {
        length: u16,
        maximum_length: u16,
        buffer: *mut u16,
    }

    #[repr(C)]
    struct ObjectAttributes {
        length: u32,
        root_directory: RawHandle,
        object_name: *const UnicodeString,
        attributes: u32,
        security_descriptor: *mut std::ffi::c_void,
        security_quality_of_service: *mut std::ffi::c_void,
    }

    #[repr(C)]
    #[derive(Default)]
    struct IoStatusBlock {
        status: i32,
        information: usize,
    }

    #[repr(C)]
    struct FileRenameInformation {
        replace_if_exists: u32,
        root_directory: RawHandle,
        file_name_length: u32,
    }

    #[link(name = "ntdll")]
    unsafe extern "system" {
        fn NtCreateFile(
            file_handle: *mut RawHandle,
            desired_access: u32,
            object_attributes: *const ObjectAttributes,
            io_status_block: *mut IoStatusBlock,
            allocation_size: *mut i64,
            file_attributes: u32,
            share_access: u32,
            create_disposition: u32,
            create_options: u32,
            ea_buffer: *mut std::ffi::c_void,
            ea_length: u32,
        ) -> i32;
        fn NtSetInformationFile(
            file_handle: RawHandle,
            io_status_block: *mut IoStatusBlock,
            file_information: *mut std::ffi::c_void,
            length: u32,
            file_information_class: u32,
        ) -> i32;
    }

    fn wide(value: &OsStr) -> Vec<u16> {
        value.encode_wide().collect()
    }

    fn nt_error(operation: &str, status: i32) -> std::io::Error {
        let kind = match status as u32 {
            0xc000_0034 | 0xc000_003a => std::io::ErrorKind::NotFound,
            0xc000_0035 => std::io::ErrorKind::AlreadyExists,
            0xc000_0022 => std::io::ErrorKind::PermissionDenied,
            _ => std::io::ErrorKind::Other,
        };
        std::io::Error::new(
            kind,
            format!("{operation} failed (NTSTATUS 0x{:08x})", status as u32),
        )
    }

    fn open_relative(
        root: Option<RawHandle>,
        name: &[u16],
        desired: u32,
        directory: bool,
        create: bool,
    ) -> std::io::Result<File> {
        let mut name = name.to_vec();
        let mut unicode = UnicodeString {
            length: (name.len() * 2) as u16,
            maximum_length: (name.len() * 2) as u16,
            buffer: name.as_mut_ptr(),
        };
        let object = ObjectAttributes {
            length: std::mem::size_of::<ObjectAttributes>() as u32,
            root_directory: root.unwrap_or(std::ptr::null_mut()),
            object_name: &mut unicode,
            attributes: OBJ_CASE_INSENSITIVE,
            security_descriptor: std::ptr::null_mut(),
            security_quality_of_service: std::ptr::null_mut(),
        };
        let mut status = IoStatusBlock::default();
        let mut handle = std::ptr::null_mut();
        let disposition = if create {
            if directory { FILE_OPEN_IF } else { FILE_CREATE }
        } else {
            FILE_OPEN
        };
        let options = FILE_SYNCHRONOUS_IO_NONALERT
            | FILE_OPEN_REPARSE_POINT
            | if directory { FILE_DIRECTORY_FILE } else { 0 };
        let result = unsafe {
            NtCreateFile(
                &mut handle,
                desired | SYNCHRONIZE,
                &object,
                &mut status,
                std::ptr::null_mut(),
                0,
                FILE_SHARE_ALL,
                disposition,
                options,
                std::ptr::null_mut(),
                0,
            )
        };
        if result < 0 {
            return Err(nt_error("safe no-reparse open", result));
        }
        let file = unsafe { File::from_raw_handle(handle) };
        let metadata = file.metadata()?;
        if metadata.file_attributes() & FILE_ATTRIBUTE_REPARSE_POINT != 0 {
            return Err(std::io::Error::other("path component is a reparse point"));
        }
        if directory != metadata.is_dir() || (!directory && !metadata.is_file()) {
            return Err(std::io::Error::other(
                "path component has unexpected file type",
            ));
        }
        Ok(file)
    }

    pub(super) fn open_directory(path: &Path) -> std::io::Result<OwnedHandle> {
        let mut components = path.components();
        let prefix = components.next().ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, "empty Windows path")
        })?;
        let Component::Prefix(prefix) = prefix else {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "Windows persistence paths must be absolute",
            ));
        };
        let root = components.next();
        if !matches!(root, Some(Component::RootDir)) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "Windows persistence paths must have a volume root",
            ));
        }
        let anchor = format!(r"\??\{}\", prefix.as_os_str().to_string_lossy());
        let anchor_wide = wide(OsStr::new(&anchor));
        let mut current = open_relative(
            None,
            &anchor_wide,
            FILE_LIST_DIRECTORY | FILE_ADD_SUBDIRECTORY,
            true,
            false,
        )?;
        for component in components {
            let Component::Normal(name) = component else {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    "Windows persistence path contains traversal",
                ));
            };
            current = open_relative(
                Some(current.as_raw_handle()),
                &wide(name),
                FILE_LIST_DIRECTORY | FILE_ADD_SUBDIRECTORY,
                true,
                true,
            )?;
        }
        Ok(current.into())
    }

    pub(super) fn open_file(path: &Path, create: bool, delete: bool) -> std::io::Result<File> {
        let parent = path
            .parent()
            .ok_or_else(|| std::io::Error::other("path has no parent"))?;
        let name = path
            .file_name()
            .ok_or_else(|| std::io::Error::other("path has no file name"))?;
        let directory = open_directory(parent)?;
        open_relative(
            Some(directory.as_raw_handle()),
            &wide(name),
            FILE_READ_DATA | FILE_WRITE_DATA | if delete { DELETE } else { 0 },
            false,
            create,
        )
    }

    pub(super) fn open_lock(path: &Path) -> std::io::Result<File> {
        match open_file(path, false, false) {
            Ok(file) => Ok(file),
            Err(_) => match open_file(path, true, false) {
                Ok(file) => Ok(file),
                Err(_) => open_file(path, false, false),
            },
        }
    }

    pub(super) fn open_read_file(path: &Path) -> std::io::Result<File> {
        let parent = path
            .parent()
            .ok_or_else(|| std::io::Error::other("path has no parent"))?;
        let name = path
            .file_name()
            .ok_or_else(|| std::io::Error::other("path has no file name"))?;
        let directory = open_directory(parent)?;
        open_relative(
            Some(directory.as_raw_handle()),
            &wide(name),
            FILE_READ_DATA,
            false,
            false,
        )
    }

    pub(super) fn remove_file(path: &Path) -> std::io::Result<()> {
        let file = open_file(path, false, true)?;
        let mut delete = 1_u8;
        let mut status = IoStatusBlock::default();
        let result = unsafe {
            NtSetInformationFile(
                file.as_raw_handle(),
                &mut status,
                (&mut delete as *mut u8).cast(),
                1,
                FILE_DISPOSITION_INFORMATION_CLASS,
            )
        };
        if result < 0 {
            Err(nt_error("safe relative delete", result))
        } else {
            Ok(())
        }
    }

    pub(super) fn replace_file(
        temp_path: &Path,
        destination: &Path,
    ) -> Result<(), AtomicWriteError> {
        let destination_parent = destination
            .parent()
            .ok_or_else(|| std::io::Error::other("destination has no parent"))
            .map_err(AtomicWriteError::Uncommitted)?;
        let destination_name = wide(
            destination
                .file_name()
                .ok_or_else(|| std::io::Error::other("destination has no file name"))
                .map_err(AtomicWriteError::Uncommitted)?,
        );
        let directory =
            open_directory(destination_parent).map_err(AtomicWriteError::Uncommitted)?;
        let temp = open_file(temp_path, false, true).map_err(AtomicWriteError::Uncommitted)?;
        let name_len = destination_name.len() * 2;
        let mut buffer = vec![0_u8; std::mem::size_of::<FileRenameInformation>() + name_len];
        let info = FileRenameInformation {
            replace_if_exists: 1,
            root_directory: directory.as_raw_handle(),
            file_name_length: name_len as u32,
        };
        unsafe {
            std::ptr::copy_nonoverlapping(
                &info as *const FileRenameInformation as *const u8,
                buffer.as_mut_ptr(),
                std::mem::size_of::<FileRenameInformation>(),
            );
            std::ptr::copy_nonoverlapping(
                destination_name.as_ptr() as *const u8,
                buffer
                    .as_mut_ptr()
                    .add(std::mem::size_of::<FileRenameInformation>()),
                name_len,
            );
        }
        let mut status = IoStatusBlock::default();
        let result = unsafe {
            NtSetInformationFile(
                temp.as_raw_handle(),
                &mut status,
                buffer.as_mut_ptr().cast(),
                buffer.len() as u32,
                FILE_RENAME_INFORMATION_CLASS,
            )
        };
        if result < 0 {
            Err(AtomicWriteError::Uncommitted(nt_error(
                "atomic safe rename",
                result,
            )))
        } else {
            Ok(())
        }
    }
}

#[cfg(windows)]
fn set_private_dir(path: &Path) -> std::io::Result<()> {
    windows_paths::open_directory(path).map(|_| ())
}

#[cfg(not(any(unix, windows)))]
fn set_private_dir(path: &Path) -> std::io::Result<()> {
    std::fs::create_dir_all(path)
}

#[cfg(unix)]
fn open_persistence_file(path: &Path, create: bool) -> std::io::Result<std::fs::File> {
    use std::os::fd::FromRawFd;
    use std::os::unix::io::AsRawFd;

    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    set_private_dir(parent)?;
    let parent = open_unix_directory(parent)?;
    let name = path.file_name().ok_or_else(|| {
        std::io::Error::new(std::io::ErrorKind::InvalidInput, "missing file name")
    })?;
    let name = os_string_cstring(name)?;
    let mut flags = libc::O_RDWR | libc::O_CLOEXEC | libc::O_NOFOLLOW;
    if create {
        flags |= libc::O_CREAT | libc::O_EXCL;
    }
    let fd = unsafe { libc::openat(parent.as_raw_fd(), name.as_ptr(), flags, 0o600) };
    if fd < 0 {
        return Err(std::io::Error::last_os_error());
    }
    let file = unsafe { std::fs::File::from_raw_fd(fd) };
    if !file.metadata()?.is_file() {
        return Err(std::io::Error::other(
            "persistence target is not a regular file",
        ));
    }
    if unsafe { libc::fchmod(file.as_raw_fd(), 0o600) } != 0 {
        return Err(std::io::Error::last_os_error());
    }
    Ok(file)
}

#[cfg(not(unix))]
fn open_persistence_file(path: &Path, create: bool) -> std::io::Result<std::fs::File> {
    #[cfg(windows)]
    {
        windows_paths::open_file(path, create, false)
    }
    #[cfg(not(windows))]
    {
        let parent = path.parent().unwrap_or_else(|| Path::new("."));
        set_private_dir(parent)?;
        let mut options = std::fs::OpenOptions::new();
        options.write(true).read(true);
        if create {
            options.create_new(true);
        }
        let file = options.open(path)?;
        if !file.metadata()?.is_file() {
            return Err(std::io::Error::other(
                "persistence target is not a regular file",
            ));
        }
        Ok(file)
    }
}

#[cfg(unix)]
fn replace_file_atomically(temp_path: &Path, destination: &Path) -> Result<(), AtomicWriteError> {
    use std::os::unix::io::AsRawFd;

    let temp_parent = temp_path.parent().unwrap_or_else(|| Path::new("."));
    let destination_parent = destination.parent().unwrap_or_else(|| Path::new("."));
    let temp_directory = open_unix_directory(temp_parent).map_err(AtomicWriteError::Uncommitted)?;
    let destination_directory =
        open_unix_directory(destination_parent).map_err(AtomicWriteError::Uncommitted)?;
    let temp_name = os_string_cstring(
        temp_path
            .file_name()
            .ok_or_else(|| std::io::Error::other("temporary path has no file name"))
            .map_err(AtomicWriteError::Uncommitted)?,
    )
    .map_err(AtomicWriteError::Uncommitted)?;
    let destination_name = os_string_cstring(
        destination
            .file_name()
            .ok_or_else(|| std::io::Error::other("destination path has no file name"))
            .map_err(AtomicWriteError::Uncommitted)?,
    )
    .map_err(AtomicWriteError::Uncommitted)?;
    if unsafe {
        libc::renameat(
            temp_directory.as_raw_fd(),
            temp_name.as_ptr(),
            destination_directory.as_raw_fd(),
            destination_name.as_ptr(),
        )
    } != 0
    {
        return Err(AtomicWriteError::Uncommitted(
            std::io::Error::last_os_error(),
        ));
    }
    destination_directory
        .sync_all()
        .map_err(AtomicWriteError::CommittedDurability)?;
    Ok(())
}

#[cfg(not(any(unix, windows)))]
fn replace_file_atomically(temp_path: &Path, destination: &Path) -> Result<(), AtomicWriteError> {
    std::fs::rename(temp_path, destination).map_err(AtomicWriteError::Uncommitted)?;
    if let Some(parent) = destination.parent() {
        std::fs::File::open(parent)
            .and_then(|parent| parent.sync_all())
            .map_err(AtomicWriteError::CommittedDurability)?;
    }
    Ok(())
}

#[cfg(windows)]
fn replace_file_atomically(temp_path: &Path, destination: &Path) -> Result<(), AtomicWriteError> {
    windows_paths::replace_file(temp_path, destination)
}

#[cfg(unix)]
fn remove_persistence_file(path: &Path) -> std::io::Result<()> {
    use std::os::unix::io::AsRawFd;
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    let directory = open_unix_directory(parent)?;
    let name = os_string_cstring(path.file_name().ok_or_else(|| {
        std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "temporary path has no name",
        )
    })?)?;
    if unsafe { libc::unlinkat(directory.as_raw_fd(), name.as_ptr(), 0) } != 0 {
        Err(std::io::Error::last_os_error())
    } else {
        Ok(())
    }
}

#[cfg(windows)]
fn remove_persistence_file(path: &Path) -> std::io::Result<()> {
    windows_paths::remove_file(path)
}

#[cfg(not(any(unix, windows)))]
fn remove_persistence_file(path: &Path) -> std::io::Result<()> {
    std::fs::remove_file(path)
}

fn write_watchlist_atomically(path: &Path, bytes: &[u8]) -> Result<(), AtomicWriteError> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    set_private_dir(parent).map_err(AtomicWriteError::Uncommitted)?;
    let file_name = path.file_name().unwrap_or_default().to_string_lossy();
    let sequence = CACHE_WRITE_COUNTER.fetch_add(1, Ordering::Relaxed);
    let temp_path = parent.join(format!(
        ".{file_name}.tmp-{}-{sequence}",
        std::process::id()
    ));
    let result = (|| {
        let mut file =
            open_persistence_file(&temp_path, true).map_err(AtomicWriteError::Uncommitted)?;
        file.write_all(bytes)
            .map_err(AtomicWriteError::Uncommitted)?;
        file.sync_all().map_err(AtomicWriteError::Uncommitted)?;
        drop(file);
        replace_file_atomically(&temp_path, path)
    })();
    if result.is_err() {
        match remove_persistence_file(&temp_path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => {
                eprintln!("warning: could not remove temporary persistence file: {error}")
            }
        }
    }
    result
}

fn write_cache_atomically(path: &Path, bytes: &[u8]) -> Result<(), AtomicWriteError> {
    write_watchlist_atomically(path, bytes)
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq)]
struct UserSettings {
    #[serde(default = "default_font_scale")]
    font_scale: f64,
    #[serde(default)]
    left_panel_width: f64,
}

fn default_font_scale() -> f64 {
    1.25
}

impl Default for UserSettings {
    fn default() -> Self {
        Self {
            font_scale: default_font_scale(),
            left_panel_width: 0.0,
        }
    }
}

fn settings_path() -> Result<PathBuf, String> {
    let root = dirs::config_dir()
        .ok_or_else(|| "Could not determine the app config directory".to_string())?;
    Ok(root.join("movie-grader").join("settings.json"))
}

fn load_settings(path: &Path) -> Result<Option<UserSettings>, String> {
    let bytes = match read_file_bounded(path, 64 * 1024) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(format!("Could not read settings: {error}")),
    };
    let settings: UserSettings = serde_json::from_slice(&bytes)
        .map_err(|error| format!("Settings file is invalid and was left unchanged: {error}"))?;
    Ok(Some(UserSettings {
        font_scale: settings.font_scale.clamp(0.8, 1.8),
        left_panel_width: if settings.left_panel_width.is_finite() {
            settings.left_panel_width.clamp(0.0, 20_000.0)
        } else {
            0.0
        },
    }))
}

fn save_settings(path: &Path, settings: &UserSettings) -> Result<(), String> {
    let parent = path
        .parent()
        .ok_or_else(|| "Settings path has no parent".to_string())?;
    set_private_dir(parent)
        .map_err(|error| format!("Could not create settings directory: {error}"))?;
    let bytes = serde_json::to_vec_pretty(settings)
        .map_err(|error| format!("Could not encode settings: {error}"))?;
    match write_watchlist_atomically(path, &bytes) {
        Ok(()) => Ok(()),
        Err(error) if error.committed() => {
            let error = error.into_io_error();
            eprintln!("warning: settings committed but directory durability failed: {error}");
            Ok(())
        }
        Err(error) => Err(format!(
            "Could not save settings: {}",
            error.into_io_error()
        )),
    }
}

fn read_file_bounded(path: &Path, limit: u64) -> std::io::Result<Vec<u8>> {
    #[cfg(unix)]
    let file = {
        use std::os::fd::FromRawFd;
        use std::os::unix::io::AsRawFd;
        let parent = path.parent().unwrap_or_else(|| Path::new("."));
        let directory = open_unix_directory(parent)?;
        let name = os_string_cstring(path.file_name().ok_or_else(|| {
            std::io::Error::new(std::io::ErrorKind::InvalidInput, "missing file name")
        })?)?;
        let fd = unsafe {
            libc::openat(
                directory.as_raw_fd(),
                name.as_ptr(),
                // O_NONBLOCK so a FIFO substituted at this leaf cannot block
                // open() before the regular-file check below rejects it; on
                // regular files the flag is inert.
                libc::O_RDONLY | libc::O_CLOEXEC | libc::O_NOFOLLOW | libc::O_NONBLOCK,
            )
        };
        if fd < 0 {
            return Err(std::io::Error::last_os_error());
        }
        let file = unsafe { std::fs::File::from_raw_fd(fd) };
        // Restore standard blocking semantics now that the target is known
        // to be a regular file.
        let flags = unsafe { libc::fcntl(fd, libc::F_GETFL) };
        if flags >= 0 {
            let _ = unsafe { libc::fcntl(fd, libc::F_SETFL, flags & !libc::O_NONBLOCK) };
        }
        file
    };
    #[cfg(not(unix))]
    let file = {
        #[cfg(windows)]
        {
            windows_paths::open_read_file(path)?
        }
        #[cfg(not(windows))]
        {
            let mut options = std::fs::OpenOptions::new();
            options.read(true).open(path)?
        }
    };
    let metadata = file.metadata()?;
    if !metadata.is_file() {
        return Err(std::io::Error::other("file is not a regular file"));
    }
    if metadata.len() > limit {
        return Err(std::io::Error::other("file exceeds size limit"));
    }
    let mut bytes = Vec::new();
    file.take(limit.saturating_add(1)).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > limit {
        return Err(std::io::Error::other("file exceeds size limit"));
    }
    Ok(bytes)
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

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
struct SuggestItem {
    id: String,
    title: String,
    year: String,
    actors: String,
    // "movie", "tvSeries" or "tvMiniSeries". Drives which source URL patterns
    // to use so a TV query never resolves to an unrelated movie.
    media_type: String,
    #[serde(default = "default_ranked")]
    ranked: bool,
}

fn default_ranked() -> bool {
    true
}

fn watchlist_path() -> Result<PathBuf, String> {
    let root =
        dirs::data_dir().ok_or_else(|| "Could not determine the app data directory".to_string())?;
    Ok(root.join("movie-grader").join("watchlist.json"))
}

fn watchlist_key(item: &SuggestItem) -> String {
    format!("{}:{}", item.media_type, item.id)
}

fn same_collection_item(left: &SuggestItem, right: &SuggestItem) -> bool {
    left.media_type == right.media_type && left.id == right.id
}

fn completion_matches_current_topic(
    current: Option<&SuggestItem>,
    completed: &SuggestItem,
) -> bool {
    current.is_some_and(|item| same_collection_item(item, completed))
}

fn collection_index(items: &[SuggestItem]) -> HashSet<(&str, &str)> {
    items
        .iter()
        .map(|item| (item.media_type.as_str(), item.id.as_str()))
        .collect()
}

fn load_watchlist(path: &Path) -> Result<Vec<SuggestItem>, String> {
    let bytes = match read_file_bounded(path, 1024 * 1024) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(format!("Could not read My Watch List: {error}")),
    };
    if bytes.len() as u64 > 1024 * 1024 {
        return Err("My Watch List file exceeded 1 MiB".to_string());
    }
    let items: Vec<SuggestItem> = serde_json::from_slice(&bytes)
        .map_err(|e| format!("Could not parse My Watch List: {e}"))?;
    let mut seen = std::collections::HashSet::new();
    Ok(items
        .into_iter()
        .filter(|item| item.media_type != "person" && seen.insert(watchlist_key(item)))
        .collect())
}

fn open_lock_file(path: &Path) -> std::io::Result<std::fs::File> {
    let parent = path.parent().unwrap_or_else(|| Path::new("."));
    set_private_dir(parent)?;
    #[cfg(unix)]
    {
        use std::os::fd::FromRawFd;
        use std::os::unix::io::AsRawFd;
        let directory = open_unix_directory(parent)?;
        let name = os_string_cstring(path.file_name().ok_or_else(|| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "lock path has no file name",
            )
        })?)?;
        let fd = unsafe {
            libc::openat(
                directory.as_raw_fd(),
                name.as_ptr(),
                libc::O_RDWR | libc::O_CREAT | libc::O_CLOEXEC | libc::O_NOFOLLOW,
                0o600,
            )
        };
        if fd < 0 {
            return Err(std::io::Error::last_os_error());
        }
        let file = unsafe { std::fs::File::from_raw_fd(fd) };
        if !file.metadata()?.is_file() {
            return Err(std::io::Error::other("lock target is not a regular file"));
        }
        if unsafe { libc::fchmod(file.as_raw_fd(), 0o600) } != 0 {
            return Err(std::io::Error::last_os_error());
        }
        Ok(file)
    }
    #[cfg(not(unix))]
    {
        #[cfg(windows)]
        {
            windows_paths::open_lock(path)
        }
        #[cfg(not(windows))]
        {
            let mut options = std::fs::OpenOptions::new();
            options.create(true).read(true).write(true).truncate(false);
            let file = options.open(path)?;
            if !file.metadata()?.is_file() {
                return Err(std::io::Error::other("lock target is not a regular file"));
            }
            Ok(file)
        }
    }
}

fn save_atomic_persistence(
    path: &Path,
    bytes: &[u8],
    label: &str,
) -> Result<Option<String>, String> {
    match write_watchlist_atomically(path, bytes) {
        Ok(()) => Ok(None),
        Err(error) if error.committed() => {
            let error = error.into_io_error();
            Ok(Some(format!(
                "{label} saved, but persistence durability sync failed: {error}"
            )))
        }
        Err(error) => Err(format!("Could not save {label}: {}", error.into_io_error())),
    }
}

struct CollectionMutation {
    items: Vec<SuggestItem>,
    changed: bool,
    warning: Option<String>,
}

fn finish_collection_mutation(
    items: Vec<SuggestItem>,
    changed: bool,
    persistence_warning: Option<String>,
    unlock_result: std::io::Result<()>,
) -> Result<CollectionMutation, String> {
    let warning = match unlock_result {
        Ok(()) => persistence_warning,
        Err(error) if changed => {
            let unlock_warning =
                format!("Collection saved, but unlocking the collection lock failed: {error}");
            Some(match persistence_warning {
                Some(save_warning) => format!("{save_warning}; {unlock_warning}"),
                None => unlock_warning,
            })
        }
        Err(error) => return Err(format!("Could not unlock collection: {error}")),
    };
    Ok(CollectionMutation {
        items,
        changed,
        warning,
    })
}

fn mutate_collection_file<F>(
    path: &Path,
    loader: fn(&Path) -> Result<Vec<SuggestItem>, String>,
    saver: fn(&Path, &[SuggestItem]) -> Result<Option<String>, String>,
    mutate: F,
) -> Result<CollectionMutation, String>
where
    F: FnOnce(&mut Vec<SuggestItem>) -> bool,
{
    use fs2::FileExt;

    let parent = path
        .parent()
        .ok_or_else(|| "Collection path has no parent".to_string())?;
    set_private_dir(parent)
        .map_err(|error| format!("Could not create collection directory: {error}"))?;
    let lock_path = path.with_extension("lock");
    let lock_file = open_lock_file(&lock_path)
        .map_err(|error| format!("Could not safely open collection lock: {error}"))?;
    lock_file
        .lock_exclusive()
        .map_err(|error| format!("Could not lock collection: {error}"))?;
    let mut items = loader(path)?;
    let changed = mutate(&mut items);
    let persistence_warning = if changed { saver(path, &items)? } else { None };
    let unlock_result = lock_file.unlock();
    finish_collection_mutation(items, changed, persistence_warning, unlock_result)
}

fn save_watchlist(path: &Path, items: &[SuggestItem]) -> Result<Option<String>, String> {
    let parent = path
        .parent()
        .ok_or_else(|| "My Watch List path has no parent".to_string())?;
    set_private_dir(parent).map_err(|e| format!("Could not create the app data directory: {e}"))?;
    let bytes = serde_json::to_vec_pretty(items)
        .map_err(|e| format!("Could not encode My Watch List: {e}"))?;
    save_atomic_persistence(path, &bytes, "My Watch List")
}

fn watchlist_contains(items: &[SuggestItem], candidate: &SuggestItem) -> bool {
    let key = (candidate.media_type.as_str(), candidate.id.as_str());
    items
        .iter()
        .any(|item| (item.media_type.as_str(), item.id.as_str()) == key)
}

fn toggle_watchlist_item(items: &mut Vec<SuggestItem>, candidate: &SuggestItem) -> bool {
    if let Some(position) = items
        .iter()
        .position(|item| same_collection_item(item, candidate))
    {
        items.remove(position);
        false
    } else {
        let mut candidate = candidate.clone();
        candidate.ranked = false;
        items.insert(0, candidate);
        true
    }
}

fn move_watchlist_item(items: &mut Vec<SuggestItem>, index: usize, delta: i32) -> bool {
    let target = if delta < 0 {
        index.checked_sub(delta.unsigned_abs() as usize)
    } else {
        index.checked_add(delta as usize)
    };
    let Some(target) = target else { return false };
    if index >= items.len() || target >= items.len() || index == target {
        return false;
    }
    let mut item = items.remove(index);
    item.ranked = true;
    items.insert(target, item);
    true
}

fn favorites_path() -> Result<PathBuf, String> {
    let root =
        dirs::data_dir().ok_or_else(|| "Could not determine the app data directory".to_string())?;
    Ok(root.join("movie-grader").join("favorites.json"))
}

fn load_favorites(path: &Path) -> Result<Vec<SuggestItem>, String> {
    let bytes = match read_file_bounded(path, 1024 * 1024) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(format!("Could not read Favorite People: {error}")),
    };
    if bytes.len() as u64 > 1024 * 1024 {
        return Err("Favorite People file exceeded 1 MiB".to_string());
    }
    let items: Vec<SuggestItem> = serde_json::from_slice(&bytes)
        .map_err(|e| format!("Could not parse Favorite People: {e}"))?;
    let mut seen = std::collections::HashSet::new();
    Ok(items
        .into_iter()
        .filter(|item| item.media_type == "person" && seen.insert(watchlist_key(item)))
        .collect())
}

fn save_favorites(path: &Path, items: &[SuggestItem]) -> Result<Option<String>, String> {
    let parent = path
        .parent()
        .ok_or_else(|| "Favorite People path has no parent".to_string())?;
    set_private_dir(parent).map_err(|e| format!("Could not create the app data directory: {e}"))?;
    let bytes = serde_json::to_vec_pretty(items)
        .map_err(|e| format!("Could not encode Favorite People: {e}"))?;
    save_atomic_persistence(path, &bytes, "Favorite People")
}

fn favorites_contains(items: &[SuggestItem], candidate: &SuggestItem) -> bool {
    let key = (candidate.media_type.as_str(), candidate.id.as_str());
    items
        .iter()
        .any(|item| (item.media_type.as_str(), item.id.as_str()) == key)
}

fn toggle_favorite_item(items: &mut Vec<SuggestItem>, candidate: &SuggestItem) -> bool {
    if let Some(position) = items
        .iter()
        .position(|item| same_collection_item(item, candidate))
    {
        items.remove(position);
        false
    } else {
        items.push(candidate.clone());
        true
    }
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
            ranked: true,
        });
    }
    Ok(out)
}

fn imdb_search_query() -> &'static str {
    r#"query($first:Int!,$query:String!,$types:[String!],$minVotes:Int!){advancedTitleSearch(first:$first,constraints:{titleTextConstraint:{searchTerm:$query},titleTypeConstraint:{anyTitleTypeIds:$types},userRatingsConstraint:{ratingsCountRange:{min:$minVotes}}},sort:{sortBy:POPULARITY,sortOrder:ASC}){edges{node{title{id titleText{text} releaseYear{year} ratingsSummary{aggregateRating voteCount} titleType{id}}}}}}"#
}

fn imdb_search(query: &str, media_type: &str) -> Result<Vec<SuggestItem>, String> {
    let types = if media_type == "tv" {
        vec!["tvSeries", "tvMiniSeries"]
    } else {
        vec!["movie"]
    };
    let payload = serde_json::json!({
        "query": imdb_search_query(),
        "variables": {
            "first": 100,
            "query": query,
            "types": types,
            "minVotes": 1_000
        }
    });
    let resp = post_json_validated(IMDB_GRAPHQL_URL, &payload, &IMDB_GRAPHQL_HEADERS)?;
    let body = read_text_response(resp)?;
    let v: serde_json::Value =
        serde_json::from_str(&body).map_err(|e| format!("IMDb search parse: {e}"))?;
    let edges = v["data"]["advancedTitleSearch"]["edges"]
        .as_array()
        .cloned()
        .ok_or_else(|| "IMDb search returned no results".to_string())?;
    let mut items = Vec::new();
    for edge in edges {
        let title = &edge["node"]["title"];
        let Some(id) = title["id"].as_str() else {
            continue;
        };
        let Some(name) = title["titleText"]["text"].as_str() else {
            continue;
        };
        let media_type = title["titleType"]["id"].as_str().unwrap_or("movie");
        if !matches!(media_type, "movie" | "tvSeries" | "tvMiniSeries") {
            continue;
        }
        items.push(SuggestItem {
            id: id.to_string(),
            title: name.to_string(),
            year: title["releaseYear"]["year"]
                .as_i64()
                .map(|year| year.to_string())
                .unwrap_or_default(),
            actors: title["ratingsSummary"]["aggregateRating"]
                .as_f64()
                .map(|rating| format!("IMDb {rating:.1}"))
                .unwrap_or_default(),
            media_type: media_type.to_string(),
            ranked: true,
        });
    }
    Ok(items)
}

// Merge the two IMDb search sources so neither one's blind spot hides titles:
// - advancedTitleSearch (GraphQL) is popularity-sorted but its min-1000-vote
//   constraint drops obscure titles (e.g. a new film with few votes) and its
//   fuzzy matching can surface unrelated popular titles instead.
// - the suggest endpoint is IMDb's own typeahead: relevance-ranked against the
//   typed query and includes low-vote titles.
// Suggest matches come first (they mirror what the user typed); GraphQL-only
// matches are appended. Deduplicated by IMDb id.
fn merge_search_items(relevant: Vec<SuggestItem>, popular: Vec<SuggestItem>) -> Vec<SuggestItem> {
    let mut seen = std::collections::HashSet::new();
    let mut merged = Vec::with_capacity(relevant.len() + popular.len());
    for item in relevant.into_iter().chain(popular) {
        if seen.insert(item.id.clone()) {
            merged.push(item);
        }
    }
    merged
}

// Combined search used by the GUI and the debug helpers. A failure in one
// source is tolerated as long as the other returns results. Both sources are
// fetched concurrently: run sequentially they would double the worst-case
// search latency (each carries a 25s timeout) and make suggest matches wait
// behind the slow GraphQL call.
fn imdb_search_merged(query: &str, media_type: &str) -> Result<Vec<SuggestItem>, String> {
    std::thread::scope(|scope| {
        let suggest_handle = scope.spawn(|| imdb_suggest(query));
        let popular = imdb_search(query, media_type);
        let relevant = suggest_handle
            .join()
            .map_err(|_| "IMDb suggest worker panicked".to_string())?;
        let relevant = relevant.map(|items| filter_by_mode(&items, media_type));
        match (popular, relevant) {
            (Ok(popular), Ok(relevant)) => Ok(merge_search_items(relevant, popular)),
            (Ok(items), Err(_)) => Ok(items),
            (Err(_), Ok(items)) => Ok(items),
            (Err(popular_err), Err(suggest_err)) => {
                Err(format!("{popular_err} (suggest fallback: {suggest_err})"))
            }
        }
    })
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

// Keyring cache state. `Absent` caches a confirmed-empty keyring read with
// a bounded TTL so the UI thread can answer credential questions without
// keyring IPC (which can block on a slow or unreachable secret service),
// while a credential added externally is still picked up without restart.
const CREDENTIAL_ABSENT_TTL: Duration = Duration::from_secs(60);

// Credential mutations (save/clear) are serialized through one lock and
// ordered by a click-time sequence number, so a slow earlier job can never
// resurrect a credential the user already cleared.
static CREDENTIAL_OP_LOCK: Mutex<()> = Mutex::new(());
static CREDENTIAL_OP_SEQ: AtomicU64 = AtomicU64::new(0);
// Stored by a credential worker (under the OP lock) when it passes the
// mutation gate: the highest sequence that actually executed. Publish gates
// compare against this instead of CREDENTIAL_OP_SEQ so a click rejected at
// queue admission (a "phantom" sequence) cannot suppress the publish of an
// older operation whose mutation already completed.
static CREDENTIAL_OP_LATEST: AtomicU64 = AtomicU64::new(0);
// Bumped when a credential mutation completes (inside the OP lock). The
// lock-free keyring read in tmdb_api_key validates this before writing the
// cache, so a read that overlaps a mutation discards its result instead of
// resurrecting stale credential state.
static CREDENTIAL_REV: AtomicU64 = AtomicU64::new(0);

// Revocation barrier: tmdb_get registers a reader for its whole lifetime
// (key retrieval through request transmission). Clear waits for the
// barrier to drain before reporting success, so a request that snapshotted
// an earlier key can never transmit it after the clear completed.
static CREDENTIAL_READER_COUNT: AtomicU64 = AtomicU64::new(0);
static CREDENTIAL_READER_LOCK: Mutex<()> = Mutex::new(());
static CREDENTIAL_READER_COND: std::sync::Condvar = std::sync::Condvar::new();

/// Registers an in-flight request that may transmit a credential.
/// Deregisters on drop and wakes a waiting clear.
struct CredentialReaderGuard;

impl CredentialReaderGuard {
    fn enter() -> Self {
        CREDENTIAL_READER_COUNT.fetch_add(1, Ordering::SeqCst);
        Self
    }
}

impl Drop for CredentialReaderGuard {
    fn drop(&mut self) {
        // The lock is held across the decrement and the notify so a waiter
        // cannot miss the wakeup between its count check and its wait.
        let _guard = CREDENTIAL_READER_LOCK.lock().unwrap();
        if CREDENTIAL_READER_COUNT.fetch_sub(1, Ordering::SeqCst) == 1 {
            CREDENTIAL_READER_COND.notify_all();
        }
    }
}

/// Blocks until every credential reader finished (clear calls this before
/// reporting success).
fn wait_credential_readers_drained() {
    let mut guard = CREDENTIAL_READER_LOCK.lock().unwrap();
    while CREDENTIAL_READER_COUNT.load(Ordering::SeqCst) > 0 {
        guard = CREDENTIAL_READER_COND.wait(guard).unwrap();
    }
}

enum CredentialSlot {
    Unloaded,
    Present(String),
    Absent(std::time::Instant),
}

fn tmdb_credential_cache() -> &'static Mutex<CredentialSlot> {
    TMDB_CREDENTIAL_CACHE.get_or_init(|| Mutex::new(CredentialSlot::Unloaded))
}

fn invalidate_tmdb_credential_cache() {
    *tmdb_credential_cache().lock().unwrap() = CredentialSlot::Unloaded;
}

/// Non-blocking credential check for the UI thread. `None` means "not yet
/// loaded from the keyring"; the authoritative read happens on a worker.
fn tmdb_credential_quick() -> Option<bool> {
    if let Ok(key) = std::env::var("TMDB_API_KEY")
        && !key.trim().is_empty()
    {
        return Some(true);
    }
    match &*tmdb_credential_cache().lock().unwrap() {
        CredentialSlot::Present(_) => Some(true),
        CredentialSlot::Absent(marked) if marked.elapsed() < CREDENTIAL_ABSENT_TTL => Some(false),
        // A stale negative marker or a cold cache: let the caller proceed;
        // the worker performs the authoritative keyring read.
        CredentialSlot::Absent(_) | CredentialSlot::Unloaded => None,
    }
}

fn tmdb_api_key() -> Result<String, String> {
    if let Ok(key) = std::env::var("TMDB_API_KEY") {
        let key = key.trim();
        if !key.is_empty() {
            return Ok(key.to_string());
        }
    }

    {
        let cache = tmdb_credential_cache().lock().unwrap();
        match &*cache {
            CredentialSlot::Present(key) => return Ok(key.clone()),
            CredentialSlot::Absent(marked) if marked.elapsed() < CREDENTIAL_ABSENT_TTL => {
                return Err("TMDB credential not configured — use Help > TMDB settings".to_string());
            }
            // A stale negative marker or a cold cache falls through to an
            // authoritative keyring read (worker threads only).
            CredentialSlot::Absent(_) | CredentialSlot::Unloaded => {}
        }
    }

    // Authoritative keyring read WITHOUT holding the credential lock: slow
    // secret-service IPC must not starve the worker pool (every caller
    // would block on the mutex). A revision snapshot taken before the read
    // validates the cache write afterwards: if a credential mutation
    // completed during the read, the mutation owns the cache state and this
    // result is discarded; the read retries against the fresh state.
    // Mutations are rare, so the bounded retry converges immediately.
    for _attempt in 0..3 {
        let revision = CREDENTIAL_REV.load(Ordering::SeqCst);
        let read = tmdb_keyring_entry()?.get_password();
        let _credential_order = CREDENTIAL_OP_LOCK
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if CREDENTIAL_REV.load(Ordering::SeqCst) != revision {
            // A mutation landed during the read; its cache state wins.
            continue;
        }
        return match read {
            Ok(key) => {
                *tmdb_credential_cache().lock().unwrap() = CredentialSlot::Present(key.clone());
                Ok(key)
            }
            Err(keyring::Error::NoEntry) => {
                *tmdb_credential_cache().lock().unwrap() =
                    CredentialSlot::Absent(std::time::Instant::now());
                Err("TMDB credential not configured — use Help > TMDB settings".to_string())
            }
            Err(e) => Err(format!(
                "Could not read TMDB credential from the system keyring: {e}"
            )),
        };
    }
    Err("The TMDB credential changed during a keyring read; retry the action".to_string())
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
    // Credential revision bumped: lock-free keyring reads in flight discard
    // their results and retry against the new state.
    CREDENTIAL_REV.fetch_add(1, Ordering::SeqCst);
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
        // Credential revision bumped: lock-free keyring reads in flight
        // discard their results and retry against the cleared state.
        CREDENTIAL_REV.fetch_add(1, Ordering::SeqCst);
    }
    result
}

// TMDB accepts a v3 API key as a query parameter or a v4 read-access token as
// a bearer token. Support both so a single TMDB_API_KEY variable works with
// either credential supplied by the user.
fn tmdb_get(url: &str) -> Result<String, String> {
    // Revocation barrier: this request may transmit the credential
    // snapshot below, so it registers as a credential reader for its whole
    // lifetime; clear waits for the barrier to drain before reporting
    // success (see wait_credential_readers_drained).
    let _credential_reader = CredentialReaderGuard::enter();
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

    let response = if bearer {
        let authorization = format!("Bearer {key}");
        get_validated(
            &request_url,
            &[
                ("Accept", "application/json"),
                ("Authorization", authorization.as_str()),
            ],
            &["Authorization"],
        )
    } else {
        get_validated(&request_url, &[("Accept", "application/json")], &[])
    }
    .map_err(|e| {
        let message = redact_secret(&e, &key);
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

const IMAGE_CACHE_MAX_BYTES: u64 = 200 * 1024 * 1024;
const IMAGE_CACHE_MAX_FILES: usize = 512;
const IMAGE_CACHE_MAX_AGE: Duration = Duration::from_secs(30 * 24 * 60 * 60);

// Slint 1.19 `Image` values are !Send, but `SharedPixelBuffer` is a cheap
// reference-counted Send/Sync pixel container: worker threads decode and
// resize once and hand the pixels to the UI thread, which only wraps them
// (no JPEG decoding on the event loop). Pixel buffers are transient — only
// the visible topic retains them; the topic cache never stores them.
#[derive(Clone)]
struct DecodedGalleryImage {
    pixels: slint::SharedPixelBuffer<slint::Rgb8Pixel>,
}

fn decode_gallery_image(bytes: &[u8]) -> Option<image::RgbImage> {
    let mut reader = image::ImageReader::new(std::io::Cursor::new(bytes))
        .with_guessed_format()
        .ok()?;
    let mut limits = image::Limits::default();
    limits.max_image_width = Some(8192);
    limits.max_image_height = Some(8192);
    limits.max_alloc = Some(128 * 1024 * 1024);
    reader.limits(limits);
    reader.decode().ok().map(image::DynamicImage::into_rgb8)
}

#[derive(Debug)]
struct ImageCachePruneReport {
    removed_bytes: u64,
    failures: Vec<String>,
}

fn prune_image_cache_with<F>(
    dir: &Path,
    max_bytes: u64,
    max_files: usize,
    max_age: Duration,
    mut remove: F,
) -> std::io::Result<ImageCachePruneReport>
where
    F: FnMut(&Path) -> std::io::Result<()>,
{
    let entries = std::fs::read_dir(dir)?;
    let mut files = Vec::new();
    let mut failures = Vec::new();
    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) => {
                failures.push(format!("Could not inspect image cache entry: {error}"));
                continue;
            }
        };
        let metadata = match entry.metadata() {
            Ok(metadata) => metadata,
            Err(error) => {
                failures.push(format!(
                    "Could not inspect {}: {error}",
                    entry.path().display()
                ));
                continue;
            }
        };
        if !metadata.is_file()
            || entry
                .path()
                .extension()
                .and_then(|extension| extension.to_str())
                != Some("jpg")
        {
            continue;
        }
        files.push((
            metadata.modified().unwrap_or(SystemTime::UNIX_EPOCH),
            metadata.len(),
            entry.path(),
        ));
    }
    files.sort_by_key(|(modified, _, path)| (*modified, path.clone()));
    let now = SystemTime::now();
    let mut remaining_bytes: u64 = files.iter().map(|(_, size, _)| *size).sum();
    let mut remaining_files = files.len();
    let mut removed_bytes = 0_u64;
    for (modified, size, path) in files {
        let expired = now.duration_since(modified).unwrap_or_default() > max_age;
        if !expired && remaining_files <= max_files && remaining_bytes <= max_bytes {
            continue;
        }
        match remove(&path) {
            Ok(()) => {
                remaining_bytes = remaining_bytes.saturating_sub(size);
                remaining_files = remaining_files.saturating_sub(1);
                removed_bytes = removed_bytes.saturating_add(size);
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                // Another maintenance pass removed it; its old size is no longer retained.
                remaining_bytes = remaining_bytes.saturating_sub(size);
                remaining_files = remaining_files.saturating_sub(1);
            }
            Err(error) => failures.push(format!("Could not remove {}: {error}", path.display())),
        }
    }
    Ok(ImageCachePruneReport {
        removed_bytes,
        failures,
    })
}

fn prune_image_cache(
    dir: &Path,
    max_bytes: u64,
    max_files: usize,
    max_age: Duration,
) -> std::io::Result<ImageCachePruneReport> {
    prune_image_cache_with(dir, max_bytes, max_files, max_age, |path| {
        std::fs::remove_file(path)
    })
}

fn report_cache_prune(report: std::io::Result<ImageCachePruneReport>) {
    match report {
        Ok(report) if report.failures.is_empty() => {
            let _ = report.removed_bytes;
        }
        Ok(report) => eprintln!(
            "warning: image cache bounds could not be fully enforced: {}",
            report.failures.join("; ")
        ),
        Err(error) => eprintln!("warning: could not enumerate image cache: {error}"),
    }
}

struct GalleryDownloadResult {
    images: Arc<[DecodedGalleryImage]>,
    complete: bool,
    requested: usize,
    succeeded: usize,
}

impl GalleryDownloadResult {
    fn resumable(&self) -> bool {
        self.requested > 0 && self.succeeded < self.requested
    }

    fn status_message(&self) -> String {
        if self.complete {
            "Done".to_string()
        } else if self.resumable() {
            format!(
                "Gallery loaded {}/{} images; it will resume when this topic is reopened.",
                self.succeeded, self.requested
            )
        } else {
            "Gallery incomplete; it will resume when this topic is reopened.".to_string()
        }
    }
}

fn download_gallery(
    urls: &[String],
    cancellation: Option<(&AtomicU64, u64)>,
) -> GalleryDownloadResult {
    let requested = urls.iter().take(6).count();
    let Some(cache_dir) = dirs::cache_dir() else {
        return GalleryDownloadResult {
            images: Arc::from([]),
            complete: requested == 0,
            requested,
            succeeded: 0,
        };
    };
    let cache_dir = cache_dir.join("movie-grader").join("images");
    if set_private_dir(&cache_dir).is_err() {
        return GalleryDownloadResult {
            images: Arc::from([]),
            complete: requested == 0,
            requested,
            succeeded: 0,
        };
    }
    report_cache_prune(prune_image_cache(
        &cache_dir,
        IMAGE_CACHE_MAX_BYTES,
        IMAGE_CACHE_MAX_FILES,
        IMAGE_CACHE_MAX_AGE,
    ));

    let mut images = Vec::new();
    for url in urls.iter().take(6) {
        if cancellation
            .is_some_and(|(generation, expected)| !request_is_current(generation, expected))
        {
            break;
        }
        let mut hasher = DefaultHasher::new();
        url.hash(&mut hasher);
        let path = cache_dir.join(format!("{:016x}.jpg", hasher.finish()));
        let mut bytes = match read_file_bounded(&path, MAX_IMAGE_RESPONSE) {
            Ok(bytes) => Some(bytes),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => None,
            Err(_) => continue,
        };
        if bytes.is_none() {
            // Single-flight: if another gallery job is already fetching this
            // URL it will populate the cache; skip instead of downloading the
            // same image twice. The topic resumes from disk when reopened.
            let Some(_image_guard) = InFlightGuard::acquire(in_flight_images(), url) else {
                continue;
            };
            let Ok(response) = get_validated(url, &[], &[]) else {
                continue;
            };
            let content_type = response.header("content-type").unwrap_or_default();
            if !content_type.starts_with("image/") {
                continue;
            }
            let Ok(downloaded) = read_bounded(response.into_reader(), MAX_IMAGE_RESPONSE, "image")
            else {
                continue;
            };
            if downloaded.is_empty()
                || cancellation
                    .is_some_and(|(generation, expected)| !request_is_current(generation, expected))
            {
                continue;
            }
            match write_cache_atomically(&path, &downloaded) {
                Ok(()) => {}
                Err(error) if error.committed() => {
                    eprintln!("warning: image cache committed but durability sync failed");
                }
                Err(_) => continue,
            }
            bytes = Some(downloaded);
        }
        let Some(bytes) = bytes else { continue };
        // The decode lock is admission control for concurrent decode memory:
        // hold it across decode+resize only. Pixel conversion and hashing run
        // outside the lock so workers overlap there. Bounds are enforced by
        // the prune before the batch and the prune after it.
        let resized = {
            // Named binding (not `_`): the guard holds the lock until the
            // end of this block.
            let _decode_guard = IMAGE_DECODE_LOCK.lock().unwrap();
            decode_gallery_image(&bytes).map(|rgb| {
                let mut resized = image::DynamicImage::ImageRgb8(rgb);
                if resized.width() > 1600 || resized.height() > 1200 {
                    resized = resized.thumbnail(1600, 1200);
                }
                resized.into_rgb8()
            })
        };
        let Some(resized) = resized else { continue };
        // RgbImage stores flat RGB triples (Container = Vec<u8>).
        let pixels = slint::SharedPixelBuffer::<slint::Rgb8Pixel>::clone_from_slice(
            resized.as_raw(),
            resized.width(),
            resized.height(),
        );
        images.push(DecodedGalleryImage { pixels });
    }
    report_cache_prune(prune_image_cache(
        &cache_dir,
        IMAGE_CACHE_MAX_BYTES,
        IMAGE_CACHE_MAX_FILES,
        IMAGE_CACHE_MAX_AGE,
    ));
    let succeeded = images.len();
    GalleryDownloadResult {
        images: images.into(),
        complete: succeeded == requested,
        requested,
        succeeded,
    }
}

// Parse the {results} array of a TMDB /search/person response into
// SuggestItem rows carrying media_type="person" (so they flow through the
// existing candidate-building path). Pure: unit-tested below.
fn parse_tmdb_persons(body: &str) -> Result<Vec<SuggestItem>, String> {
    let v: serde_json::Value =
        serde_json::from_str(body).map_err(|e| format!("TMDB search parse: {e}"))?;
    let mut out = Vec::new();
    for r in v["results"].as_array().into_iter().flatten() {
        out.push(SuggestItem {
            id: r["id"].as_i64().unwrap_or(0).to_string(),
            title: r["name"].as_str().unwrap_or("").to_string(),
            year: String::new(),
            actors: r["known_for_department"].as_str().unwrap_or("").to_string(),
            media_type: "person".to_string(),
            ranked: true,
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
struct PreparedFilmographyRow {
    title: String,
    detail: String,
    tmdb_id: String,
    media_type: String,
}

#[derive(Clone)]
struct PersonFilmography {
    name: String,
    department: String,
    biography: String,
    cast: Vec<FilmEntry>,
    directed: Vec<FilmEntry>,
    images: Vec<String>,
    ready_rows: Vec<PreparedFilmographyRow>,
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
fn parse_tmdb_credits_value(
    v: &serde_json::Value,
) -> (String, String, Vec<FilmEntry>, Vec<FilmEntry>) {
    let name = v["name"].as_str().unwrap_or("").to_string();
    let department = v["known_for_department"].as_str().unwrap_or("").to_string();

    let credits = if v["combined_credits"].is_object() {
        &v["combined_credits"]
    } else {
        &v["credits"]
    };

    let cast = credits["cast"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|c| FilmEntry {
            title: c["title"]
                .as_str()
                .or_else(|| c["name"].as_str())
                .unwrap_or("")
                .to_string(),
            year: film_year(c),
            role: c["character"].as_str().unwrap_or("").to_string(),
            rating: c["vote_average"].as_f64().unwrap_or(0.0),
            tmdb_id: c["id"].as_i64().unwrap_or(0).to_string(),
            media_type: c["media_type"].as_str().unwrap_or("movie").to_string(),
        })
        .collect();

    let directed = credits["crew"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|c| c["job"].as_str() == Some("Director"))
        .map(|c| FilmEntry {
            title: c["title"]
                .as_str()
                .or_else(|| c["name"].as_str())
                .unwrap_or("")
                .to_string(),
            year: film_year(c),
            role: "Directed".to_string(),
            rating: c["vote_average"].as_f64().unwrap_or(0.0),
            tmdb_id: c["id"].as_i64().unwrap_or(0).to_string(),
            media_type: c["media_type"].as_str().unwrap_or("movie").to_string(),
        })
        .collect();

    (name, department, cast, directed)
}

#[cfg(test)]
fn parse_tmdb_credits(
    body: &str,
) -> Result<(String, String, Vec<FilmEntry>, Vec<FilmEntry>), String> {
    let v: serde_json::Value =
        serde_json::from_str(body).map_err(|e| format!("TMDB credits parse: {e}"))?;
    Ok(parse_tmdb_credits_value(&v))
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
    let (name, department, cast, directed) = parse_tmdb_credits_value(&v);
    let mut filmography = PersonFilmography {
        name,
        department,
        biography: v["biography"].as_str().unwrap_or("").to_string(),
        cast,
        directed,
        images,
        ready_rows: Vec::new(),
    };
    filmography.ready_rows = prepare_filmography(&filmography);
    Ok(filmography)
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
    let resp = post_json_validated(IMDB_GRAPHQL_URL, &payload, &IMDB_GRAPHQL_HEADERS)?;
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
            ranked: true,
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
    let resp = post_json_validated(IMDB_GRAPHQL_URL, &payload, &IMDB_GRAPHQL_HEADERS)?;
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

fn prepare_filmography(person: &PersonFilmography) -> Vec<PreparedFilmographyRow> {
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
        .map(|(film, role)| PreparedFilmographyRow {
            title: format!("{} ({})", film.title, film.year),
            detail: if role == "Acting" && !film.role.is_empty() {
                format!("{} · Acting · {:.1}", film.role, film.rating)
            } else {
                format!("{role} · {:.1}", film.rating)
            },
            tmdb_id: film.tmdb_id.clone(),
            media_type: film.media_type.clone(),
        })
        .collect()
}

fn ui_filmography(person: &PersonFilmography) -> Vec<FilmographyItem> {
    person
        .ready_rows
        .iter()
        .map(|row| FilmographyItem {
            title: SharedString::from(row.title.clone()),
            detail: SharedString::from(row.detail.clone()),
            tmdb_id: SharedString::from(row.tmdb_id.clone()),
            media_type: SharedString::from(row.media_type.clone()),
        })
        .collect()
}

fn ui_gallery(images: Arc<[DecodedGalleryImage]>, caption: &str) -> Vec<GalleryImage> {
    // Pixels were decoded and resized on a worker thread; wrapping them in a
    // Slint image here is a reference-count handoff, not a re-decode.
    images
        .iter()
        .map(|source| GalleryImage {
            source: slint::Image::from_rgb8(source.pixels.clone()),
            caption: SharedString::from(caption),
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
        ranked: true,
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
    let imdb_result = if cancelled() {
        ("-".to_string(), "IMDb: request cancelled".to_string())
    } else {
        match imdb_rating(tt_id) {
            Ok((r, v)) => (format!("{r:.1}/10"), fmt_votes(v)),
            Err(e) => ("-".to_string(), format!("IMDb: {e}")),
        }
    };
    let rt_result = if cancelled() {
        ("-".to_string(), "RT: request cancelled".to_string())
    } else {
        let url = rt_resolve(title, year, media_type).ok().flatten();
        match url
            .filter(|_| !cancelled())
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
        }
    };
    let mc_result = if cancelled() {
        ("-".to_string(), "Metacritic: request cancelled".to_string())
    } else {
        let url = mc_resolve(title, year, media_type).ok().flatten();
        match url
            .filter(|_| !cancelled())
            .and_then(|url| mc_scores(&url).ok())
        {
            Some(s) => (
                format!("{}/100", s.metascore),
                format!("{} | {} reviews", s.quality, s.review_count),
            ),
            None => ("-".to_string(), "Metacritic: not found".to_string()),
        }
    };
    let lb_result = if cancelled() {
        (
            "-".to_string(),
            "Letterboxd: request cancelled".to_string(),
            Vec::new(),
            Vec::new(),
        )
    } else {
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
    };
    // Single warm credential check for both the credits gate and the
    // streaming default message (the original code checked twice).
    let tmdb_credential_ok = tmdb_api_key().is_ok();
    let tmdb_result = if cancelled() {
        Err("TMDB: request cancelled".to_string())
    } else if tmdb_credential_ok {
        tmdb_title_credits(tt_id, media_type)
    } else {
        Err("Add TMDB credential in Help > TMDB Settings to load streaming platforms.".to_string())
    };

    let (imdb_score, imdb_detail) = imdb_result;
    let (rt_score, rt_detail) = rt_result;
    let (mc_score, mc_detail) = mc_result;
    let (lb_score, lb_detail, mut director, mut cast) = lb_result;
    let mut images = Vec::new();
    let mut summary = String::new();
    let mut streaming = if tmdb_credential_ok {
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

fn clear_topic_ui(
    ui: &AppWindow,
    item: &SuggestItem,
    watchlist: &[SuggestItem],
    favorites: &[SuggestItem],
) {
    let is_person = item.media_type == "person";
    ui.set_current_in_watchlist(watchlist_contains(watchlist, item));
    ui.set_current_in_favorites(favorites_contains(favorites, item));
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

// Topic cache entries never retain decoded gallery pixels: 40 cached topics
// times six full-size images would pin hundreds of megabytes. Galleries are
// resumed from the on-disk image cache through worker jobs on every open, so
// only the visible topic holds pixel buffers.
#[derive(Clone)]
enum CachedTopic {
    Title {
        scores: AllScores,
        revision: u64,
    },
    Person {
        filmography: PersonFilmography,
        revision: u64,
    },
}

fn topic_cache_key(item: &SuggestItem) -> String {
    format!("{}:{}", item.media_type, item.id)
}

fn apply_person_topic(
    ui: &AppWindow,
    f: PersonFilmography,
    gallery_images: Arc<[DecodedGalleryImage]>,
) {
    let caption = f.name.clone();
    ui.set_filmography(SharedString::from(format!("{} — {}", f.name, f.department)));
    ui.set_summary(SharedString::from(f.biography.clone()));
    ui.set_streaming_platforms(SharedString::from(""));
    ui.set_filmography_entries(ModelRc::from(Rc::new(VecModel::from(ui_filmography(&f)))));
    ui.set_gallery_images(ModelRc::from(Rc::new(VecModel::from(ui_gallery(
        gallery_images,
        &caption,
    )))));
}

fn apply_title_topic(
    ui: &AppWindow,
    scores: AllScores,
    gallery_images: Arc<[DecodedGalleryImage]>,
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
        gallery_images,
        caption,
    )))));
}

fn cached_topic_revision(topic: &CachedTopic) -> u64 {
    match topic {
        CachedTopic::Person { revision, .. } | CachedTopic::Title { revision, .. } => *revision,
    }
}

fn merge_cached_topic(existing: CachedTopic, incoming: CachedTopic) -> CachedTopic {
    match (existing, incoming) {
        (
            CachedTopic::Person {
                filmography: old_filmography,
                revision: old_revision,
            },
            CachedTopic::Person {
                filmography: new_filmography,
                revision: new_revision,
            },
        ) => CachedTopic::Person {
            filmography: if new_revision >= old_revision {
                new_filmography
            } else {
                old_filmography
            },
            revision: old_revision.max(new_revision),
        },
        (
            CachedTopic::Title {
                scores: old_scores,
                revision: old_revision,
            },
            CachedTopic::Title {
                scores: new_scores,
                revision: new_revision,
            },
        ) => CachedTopic::Title {
            scores: if new_revision >= old_revision {
                new_scores
            } else {
                old_scores
            },
            revision: old_revision.max(new_revision),
        },
        (_, incoming) => incoming,
    }
}

fn insert_cached_topic(
    cache: &Arc<Mutex<BoundedCache<String, CachedTopic>>>,
    key: String,
    incoming: CachedTopic,
    cancellation: Option<(&AtomicU64, u64)>,
) {
    let mut cache = cache.lock().unwrap();
    // Re-check the generation under the cache lock: a job superseded while
    // its fetch was running — or a credential invalidation that bumped the
    // generation after the cache was cleared — must not write stale data
    // back into the cache.
    if cancellation.is_some_and(|(generation, expected)| !request_is_current(generation, expected))
    {
        return;
    }
    let incoming_revision = cached_topic_revision(&incoming);
    let merged = match cache.get_cloned(&key) {
        Some(existing) => merge_cached_topic(existing, incoming),
        None => incoming,
    };
    debug_assert!(cached_topic_revision(&merged) >= incoming_revision);
    cache.insert(key, merged);
}

/// Bounded gallery descriptor: only the image URL list and the subject
/// caption. Extracted from a cached topic so the worker closure never
/// retains the full filmography/scores payload.
struct GalleryDescriptor {
    urls: Vec<String>,
    subject: String,
}

fn gallery_descriptor(cached: &CachedTopic, caption: &str) -> GalleryDescriptor {
    match cached {
        CachedTopic::Person { filmography, .. } => GalleryDescriptor {
            urls: filmography.images.clone(),
            subject: filmography.name.clone(),
        },
        CachedTopic::Title { scores, .. } => GalleryDescriptor {
            urls: scores.images.clone(),
            subject: caption.to_string(),
        },
    }
}

fn queue_cached_topic_gallery(
    ui_weak: slint::Weak<AppWindow>,
    gallery: GalleryDescriptor,
    topic_generation: Arc<AtomicU64>,
    generation: u64,
) -> bool {
    // Gallery pixels are never retained in the topic cache; every open
    // resumes them from the on-disk image cache through a worker job.
    let failure_generation = topic_generation.clone();
    let queue_ui = ui_weak.clone();
    let queued_generation = topic_generation.clone();
    let GalleryDescriptor { urls, subject } = gallery;
    let queued = spawn_worker_job(Some((queued_generation, generation)), move || {
        let result = download_gallery(&urls, Some((&topic_generation, generation)));
        let gallery_status = result.status_message();
        let gallery_images = result.images.clone();
        invoke_event_loop_or_report("background topic completion", move || {
            if !request_is_current(&topic_generation, generation) {
                return;
            }
            let Some(ui) = ui_weak.upgrade() else { return };
            ui.set_gallery_images(ModelRc::from(Rc::new(VecModel::from(ui_gallery(
                gallery_images,
                &subject,
            )))));
            ui.set_status_text(SharedString::from(gallery_status));
        });
    });
    if !queued {
        report_worker_queue_full(
            &queue_ui,
            &failure_generation,
            generation,
            "Gallery could not resume: background work queue is full. Details remain available.",
        );
    }
    queued
}

fn load_topic(
    ui_weak: slint::Weak<AppWindow>,
    item: SuggestItem,
    topic_cache: Arc<Mutex<BoundedCache<String, CachedTopic>>>,
    topic_generation: Arc<AtomicU64>,
    watchlist: Arc<Mutex<Vec<SuggestItem>>>,
    favorites: Arc<Mutex<Vec<SuggestItem>>>,
) {
    let generation = topic_generation.fetch_add(1, Ordering::SeqCst) + 1;
    let Some(ui) = ui_weak.upgrade() else { return };
    clear_topic_ui(
        &ui,
        &item,
        &watchlist.lock().unwrap(),
        &favorites.lock().unwrap(),
    );
    let cache_key = topic_cache_key(&item);
    let cached = topic_cache.lock().unwrap().get_cloned(&cache_key);
    if let Some(cached) = cached {
        // Extract the bounded gallery descriptor first: the worker closure
        // retains only the URL list and subject, and the cached topic can be
        // moved into the UI application instead of cloned a second time.
        let gallery = gallery_descriptor(&cached, &item.title);
        match cached {
            CachedTopic::Person { filmography, .. } => {
                apply_person_topic(&ui, filmography, Arc::from([]));
            }
            CachedTopic::Title { scores, .. } => {
                apply_title_topic(&ui, scores, Arc::from([]), &item.title);
            }
        }
        ui.set_loading(false);
        // Scores/filmography apply instantly from the cache; the gallery is
        // always resumed from the on-disk image cache on a worker so decoded
        // pixels are never retained in the long-lived topic cache.
        ui.set_status_text(SharedString::from("Loaded from cache; loading gallery..."));
        drop(ui);
        queue_cached_topic_gallery(ui_weak.clone(), gallery, topic_generation, generation);
        return;
    }
    drop(ui);

    let queue_ui = ui_weak.clone();
    let failure_generation = topic_generation.clone();
    let queued_generation = topic_generation.clone();
    if !spawn_worker_job(Some((queued_generation, generation)), move || {
        if item.media_type == "person" {
            let result = tmdb_person_filmography(&item.id);
            let f = match result {
                Ok(f) => f,
                Err(e) => {
                    invoke_event_loop_or_report("background topic completion", move || {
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

            insert_cached_topic(
                &topic_cache,
                cache_key.clone(),
                CachedTopic::Person {
                    filmography: f.clone(),
                    revision: generation,
                },
                Some((&topic_generation, generation)),
            );
            if !request_is_current(&topic_generation, generation) {
                return;
            }
            let first_ui = ui_weak.clone();
            let first_generation = topic_generation.clone();
            let first_filmography = f.clone();
            invoke_event_loop_or_report("background topic completion", move || {
                if !request_is_current(&first_generation, generation) {
                    return;
                }
                let Some(ui) = first_ui.upgrade() else { return };
                apply_person_topic(&ui, first_filmography, Arc::from([]));
                ui.set_loading(false);
                ui.set_status_text(SharedString::from("Details loaded; loading gallery..."));
            });

            // Bounded gallery descriptor: the full filmography is dropped
            // before the gallery phase so only the URL list and caption stay
            // resident during image I/O and decoding.
            let gallery = GalleryDescriptor {
                urls: f.images.clone(),
                subject: f.name.clone(),
            };
            drop(f);
            let gallery_result =
                download_gallery(&gallery.urls, Some((&topic_generation, generation)));
            let gallery_status = gallery_result.status_message();
            let gallery_images = gallery_result.images.clone();
            let subject = gallery.subject;
            let gallery_ui = ui_weak.clone();
            let gallery_generation = topic_generation.clone();
            invoke_event_loop_or_report("background topic completion", move || {
                if !request_is_current(&gallery_generation, generation) {
                    return;
                }
                let Some(ui) = gallery_ui.upgrade() else {
                    return;
                };
                ui.set_gallery_images(ModelRc::from(Rc::new(VecModel::from(ui_gallery(
                    gallery_images,
                    &subject,
                )))));
                ui.set_status_text(SharedString::from(gallery_status));
            });
        } else {
            let scores = fetch_all_scores(
                &item.title,
                &item.year,
                &item.id,
                &item.media_type,
                Some((&topic_generation, generation)),
            );
            insert_cached_topic(
                &topic_cache,
                cache_key.clone(),
                CachedTopic::Title {
                    scores: scores.clone(),
                    revision: generation,
                },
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
            invoke_event_loop_or_report("background topic completion", move || {
                if !request_is_current(&first_generation, generation) {
                    return;
                }
                let Some(ui) = first_ui.upgrade() else { return };
                apply_title_topic(&ui, first_scores, Arc::from([]), &first_caption);
                ui.set_loading(false);
                ui.set_status_text(SharedString::from("Ratings loaded; loading gallery..."));
            });

            // Bounded gallery descriptor: the full scores payload is dropped
            // before the gallery phase (as in the person branch).
            let gallery = GalleryDescriptor {
                urls: scores.images.clone(),
                subject: gallery_caption,
            };
            drop(scores);
            let gallery_result =
                download_gallery(&gallery.urls, Some((&topic_generation, generation)));
            let gallery_status = gallery_result.status_message();
            let gallery_images = gallery_result.images.clone();
            let subject = gallery.subject;
            let gallery_ui = ui_weak.clone();
            let gallery_generation = topic_generation.clone();
            invoke_event_loop_or_report("background topic completion", move || {
                if !request_is_current(&gallery_generation, generation) {
                    return;
                }
                let Some(ui) = gallery_ui.upgrade() else {
                    return;
                };
                ui.set_gallery_images(ModelRc::from(Rc::new(VecModel::from(ui_gallery(
                    gallery_images,
                    &subject,
                )))));
                ui.set_status_text(SharedString::from(gallery_status));
            });
        }
    }) {
        report_worker_queue_full(
            &queue_ui,
            &failure_generation,
            generation,
            "Could not load details: background work queue is full. Try again.",
        );
    }
}

fn publish_search_results(
    ui: &AppWindow,
    items: &[SuggestItem],
    mode: &str,
    cached: bool,
    watchlist: &[SuggestItem],
    favorites: &[SuggestItem],
) {
    let mut ranked_count = 0;
    let watchlist_index = collection_index(watchlist);
    let favorites_index = collection_index(favorites);
    let candidates: Vec<Candidate> = items
        .iter()
        .map(|it| {
            let rank = if mode == "watchlist" && it.ranked {
                ranked_count += 1;
                ranked_count
            } else {
                0
            };
            Candidate {
                id: SharedString::from(it.id.clone()),
                title: SharedString::from(it.title.clone()),
                year: SharedString::from(it.year.clone()),
                actors: SharedString::from(it.actors.clone()),
                media_type: SharedString::from(it.media_type.clone()),
                in_watchlist: watchlist_index.contains(&(it.media_type.as_str(), it.id.as_str())),
                in_favorites: favorites_index.contains(&(it.media_type.as_str(), it.id.as_str())),
                rank,
            }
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

    // Debug helper: verify the complete movie/TV search result set without opening the GUI.
    //   movie-grader --search-test "star wars" movie
    if args.first().map(|s| s == "--search-test").unwrap_or(false) {
        let query = args.get(1).map(|s| s.as_str()).unwrap_or("star wars");
        let mode = args.get(2).map(|s| s.as_str()).unwrap_or("movie");
        let items = imdb_search_merged(query, mode)?;
        println!("{mode} candidates for {query:?}: {}", items.len());
        for (index, item) in items.iter().enumerate() {
            println!(
                "  [{index}] {} ({}) [{}] {}",
                item.title, item.year, item.media_type, item.actors
            );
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
            imdb_search_merged(query, mode)?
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
    // Non-blocking startup: initialize from the cached state and let a
    // worker perform the authoritative keyring read, published via the
    // event loop, so a slow secret service cannot stall app launch.
    ui.set_tmdb_configured(tmdb_credential_quick() == Some(true));
    let ui_credential_probe = ui.as_weak();
    // Sequence captured before the probe: a credential action that lands
    // while the probe runs owns the published state instead.
    let probe_seq = CREDENTIAL_OP_SEQ.load(Ordering::SeqCst);
    spawn_worker_job(None, move || {
        let configured = tmdb_api_key().is_ok();
        if CREDENTIAL_OP_SEQ.load(Ordering::SeqCst) != probe_seq {
            return;
        }
        invoke_event_loop_or_report("TMDB credential probe", move || {
            // Re-check at publish time: a credential action may have landed
            // while this callback was queued.
            if CREDENTIAL_OP_SEQ.load(Ordering::SeqCst) != probe_seq {
                return;
            }
            if let Some(ui) = ui_credential_probe.upgrade() {
                ui.set_tmdb_configured(configured);
            }
        });
    });
    ui.set_candidates(ModelRc::from(Rc::new(VecModel::from(
        Vec::<Candidate>::new(),
    ))));
    ui.set_filmography_entries(ModelRc::from(Rc::new(VecModel::from(
        Vec::<FilmographyItem>::new(),
    ))));
    ui.set_gallery_images(ModelRc::from(Rc::new(VecModel::from(
        Vec::<GalleryImage>::new(),
    ))));
    let settings_file = settings_path()?;
    let (settings, save_settings_on_exit) = match load_settings(&settings_file) {
        Ok(Some(settings)) => (settings, true),
        Ok(None) => (UserSettings::default(), true),
        Err(error) => {
            ui.set_status_text(SharedString::from(error));
            (UserSettings::default(), false)
        }
    };
    ui.set_font_scale(settings.font_scale as f32);
    ui.set_font_scale_label(SharedString::from(format!(
        "{}%",
        (settings.font_scale * 100.0).round() as i32
    )));
    if settings.left_panel_width > 0.0 {
        ui.set_left_panel_width(settings.left_panel_width as f32);
    }

    // The watch list is local app data; titles are persisted by stable provider id and media type.
    let watchlist_file = watchlist_path()?;
    let initial_watchlist = match load_watchlist(&watchlist_file) {
        Ok(items) => items,
        Err(error) => {
            ui.set_status_text(SharedString::from(error));
            Vec::new()
        }
    };
    let watchlist = Arc::new(Mutex::new(initial_watchlist));

    let favorites_file = favorites_path()?;
    let initial_favorites = match load_favorites(&favorites_file) {
        Ok(items) => items,
        Err(error) => {
            ui.set_status_text(SharedString::from(error));
            Vec::new()
        }
    };
    let favorites = Arc::new(Mutex::new(initial_favorites));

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
        let watchlist = watchlist.clone();
        let favorites = favorites.clone();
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
            let mode = mode.to_string();
            let cache_key = format!("{}:{}", mode, query.trim().to_lowercase());
            // Duplicate submissions of the current in-flight search are
            // ignored: re-running would cancel the pending result through the
            // generation bump and pay for the same network round trip twice.
            // A submission whose holder is already stale (e.g. A -> B -> A)
            // is allowed through; acquire allocates the generation itself so
            // the map token and the job generation can never desync.
            let Some((in_flight, generation)) =
                SearchInFlightGuard::acquire(&cache_key, &request_generation)
            else {
                return;
            };
            if let Some(ui) = ui_weak.upgrade() {
                ui.set_results_title(SharedString::from("Results"));
            }
            if let Some(items) = search_results_cache.lock().unwrap().get_cloned(&cache_key) {
                if let Some(ui) = ui_weak.upgrade() {
                    *suggest_cache.lock().unwrap() = items.clone();
                    publish_search_results(
                        &ui,
                        &items,
                        &mode,
                        true,
                        &watchlist.lock().unwrap(),
                        &favorites.lock().unwrap(),
                    );
                }
                return;
            }
            // Quick, non-blocking credential check: keyring IPC must not run
            // on the UI thread. `None` means "not loaded yet" — the worker
            // performs the authoritative read and reports a missing
            // credential through the normal search-error path.
            if mode == "person" && tmdb_credential_quick() == Some(false) {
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
            let queue_ui = ui.clone();
            let suggest_cache = suggest_cache.clone();
            let search_results_cache = search_results_cache.clone();
            let person_lookup_cache = person_lookup_cache.clone();
            let request_generation = request_generation.clone();
            let failure_generation = request_generation.clone();
            let watchlist = watchlist.clone();
            let favorites = favorites.clone();
            let queued_generation = request_generation.clone();
            if !spawn_worker_job(Some((queued_generation, generation)), move || {
                let _in_flight = in_flight;
                let result = if mode == "person" {
                    tmdb_person_search(&query)
                } else {
                    imdb_search_merged(&query, &mode)
                };
                invoke_event_loop_or_report("background topic completion", move || {
                    if request_generation.load(Ordering::SeqCst) != generation {
                        return;
                    }
                    let Some(ui) = ui.upgrade() else { return };
                    match result {
                        Ok(items) => {
                            // Re-check the generation under the cache locks,
                            // taking them in the order credential
                            // invalidation clears them (search, then person):
                            // a superseded result can never repopulate a
                            // cache that was cleared after this check began.
                            let mut cache = search_results_cache.lock().unwrap();
                            if request_generation.load(Ordering::SeqCst) != generation {
                                return;
                            }
                            cache.insert(cache_key, items.clone());
                            if mode == "person" {
                                let mut lookup = person_lookup_cache.lock().unwrap();
                                for item in &items {
                                    lookup.insert(item.title.trim().to_lowercase(), item.clone());
                                }
                            }
                            drop(cache);
                            *suggest_cache.lock().unwrap() = items.clone();
                            publish_search_results(
                                &ui,
                                &items,
                                &mode,
                                false,
                                &watchlist.lock().unwrap(),
                                &favorites.lock().unwrap(),
                            );
                        }
                        Err(e) => {
                            ui.set_status_text(SharedString::from(format!("Search failed: {e}")));
                            ui.set_loading(false);
                        }
                    }
                });
            }) {
                report_worker_queue_full(
                    &queue_ui,
                    &failure_generation,
                    generation,
                    "Search could not start: background work queue is full. Try again.",
                );
            }
        });
    }

    let navigation_history: Arc<Mutex<Vec<SuggestItem>>> = Arc::new(Mutex::new(Vec::new()));
    let current_topic: Arc<Mutex<Option<SuggestItem>>> = Arc::new(Mutex::new(None));

    {
        let ui_weak = ui.as_weak();
        let suggest_cache = suggest_cache.clone();
        let search_results_cache = search_results_cache.clone();
        let request_generation = request_generation.clone();
        let watchlist = watchlist.clone();
        let favorites = favorites.clone();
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
                    publish_search_results(
                        &ui,
                        &items,
                        &media,
                        true,
                        &watchlist.lock().unwrap(),
                        &favorites.lock().unwrap(),
                    );
                }
                return;
            }
            if let Some(ui) = ui_weak.upgrade() {
                ui.set_loading(true);
                ui.set_status_text(SharedString::from("Loading top list..."));
            }
            let ui = ui_weak.clone();
            let queue_ui = ui.clone();
            let suggest_cache = suggest_cache.clone();
            let search_results_cache = search_results_cache.clone();
            let request_generation = request_generation.clone();
            let failure_generation = request_generation.clone();
            let watchlist = watchlist.clone();
            let favorites = favorites.clone();
            let queued_generation = request_generation.clone();
            if !spawn_worker_job(Some((queued_generation, generation)), move || {
                let result = imdb_top_list(&media, &genre);
                invoke_event_loop_or_report("background topic completion", move || {
                    if request_generation.load(Ordering::SeqCst) != generation {
                        return;
                    }
                    let Some(ui) = ui.upgrade() else { return };
                    match result {
                        Ok(items) => {
                            // Generation re-check under the cache lock, as in
                            // on_search: a superseded result must not
                            // repopulate a cache that credential
                            // invalidation just cleared.
                            let mut cache = search_results_cache.lock().unwrap();
                            if request_generation.load(Ordering::SeqCst) != generation {
                                return;
                            }
                            cache.insert(cache_key, items.clone());
                            drop(cache);
                            *suggest_cache.lock().unwrap() = items.clone();
                            publish_search_results(
                                &ui,
                                &items,
                                &media,
                                false,
                                &watchlist.lock().unwrap(),
                                &favorites.lock().unwrap(),
                            );
                        }
                        Err(e) => {
                            ui.set_loading(false);
                            ui.set_status_text(SharedString::from(format!("Top list failed: {e}")));
                        }
                    }
                });
            }) {
                report_worker_queue_full(
                    &queue_ui,
                    &failure_generation,
                    generation,
                    "Top list could not start: background work queue is full. Try again.",
                );
            }
        });
    }

    {
        let ui_weak = ui.as_weak();
        let suggest_cache = suggest_cache.clone();
        let history = navigation_history.clone();
        let current = current_topic.clone();
        let topic_cache = topic_cache.clone();
        let topic_generation = topic_generation.clone();
        let watchlist = watchlist.clone();
        let favorites = favorites.clone();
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
                watchlist.clone(),
                favorites.clone(),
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
        let watchlist = watchlist.clone();
        let favorites = favorites.clone();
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
                    ranked: true,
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
                    watchlist.clone(),
                    favorites.clone(),
                );
                return;
            }
            let generation = topic_generation.fetch_add(1, Ordering::SeqCst) + 1;
            if let Some(ui) = ui_click.upgrade() {
                ui.set_loading(true);
                ui.set_status_text(SharedString::from("Finding person..."));
            }
            let ui_for_result = ui_click.clone();
            let queue_ui = ui_for_result.clone();
            let history = history.clone();
            let current = current.clone();
            let topic_cache = topic_cache.clone();
            let topic_generation = topic_generation.clone();
            let failure_generation = topic_generation.clone();
            let person_lookup_cache = person_lookup_cache.clone();
            let watchlist = watchlist.clone();
            let favorites = favorites.clone();
            let queued_generation = topic_generation.clone();
            if !spawn_worker_job(Some((queued_generation, generation)), move || {
                let result = tmdb_person_search(&name).and_then(|matches| {
                    matches
                        .into_iter()
                        .next()
                        .ok_or_else(|| "No TMDB person matched that name".to_string())
                });
                invoke_event_loop_or_report("background topic completion", move || {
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
                                watchlist.clone(),
                                favorites.clone(),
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
            }) {
                report_worker_queue_full(
                    &queue_ui,
                    &failure_generation,
                    generation,
                    "Person search could not start: background work queue is full. Try again.",
                );
            }
        });
    }

    {
        let ui_credit = ui.as_weak();
        let history = navigation_history.clone();
        let current = current_topic.clone();
        let topic_cache = topic_cache.clone();
        let topic_generation = topic_generation.clone();
        let watchlist = watchlist.clone();
        let favorites = favorites.clone();
        ui.on_click_credit(move |tmdb_id, media_type| {
            let ui = ui_credit.clone();
            let queue_ui = ui.clone();
            let history = history.clone();
            let current = current.clone();
            let topic_cache = topic_cache.clone();
            let topic_generation = topic_generation.clone();
            let failure_generation = topic_generation.clone();
            let watchlist = watchlist.clone();
            let favorites = favorites.clone();
            let tmdb_id = tmdb_id.to_string();
            let media_type = media_type.to_string();
            let generation = topic_generation.fetch_add(1, Ordering::SeqCst) + 1;
            if let Some(window) = ui.upgrade() {
                window.set_loading(true);
                window.set_status_text(SharedString::from("Loading selected credit..."));
            }
            let queued_generation = topic_generation.clone();
            if !spawn_worker_job(Some((queued_generation, generation)), move || {
                let result = tmdb_credit_topic(&tmdb_id, &media_type);
                invoke_event_loop_or_report("background topic completion", move || {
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
                            load_topic(
                                ui,
                                topic,
                                topic_cache.clone(),
                                topic_generation.clone(),
                                watchlist.clone(),
                                favorites.clone(),
                            );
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
            }) {
                report_worker_queue_full(
                    &queue_ui,
                    &failure_generation,
                    generation,
                    "Selected credit could not load: background work queue is full. Try again.",
                );
            }
        });
    }

    {
        let ui_back = ui.as_weak();
        let history = navigation_history.clone();
        let current = current_topic.clone();
        let topic_cache = topic_cache.clone();
        let topic_generation = topic_generation.clone();
        let watchlist = watchlist.clone();
        let favorites = favorites.clone();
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
                watchlist.clone(),
                favorites.clone(),
            );
        });
    }

    {
        let ui_weak = ui.as_weak();
        let suggest_cache = suggest_cache.clone();
        let watchlist = watchlist.clone();
        let favorites = favorites.clone();
        let request_generation = request_generation.clone();
        ui.on_show_watchlist(move || {
            request_generation.fetch_add(1, Ordering::SeqCst);
            let items = watchlist.lock().unwrap().clone();
            *suggest_cache.lock().unwrap() = items.clone();
            if let Some(ui) = ui_weak.upgrade() {
                ui.set_query_text(SharedString::from(""));
                ui.set_results_title(SharedString::from("My Watch List"));
                publish_search_results(
                    &ui,
                    &items,
                    "watchlist",
                    false,
                    &items,
                    &favorites.lock().unwrap(),
                );
                ui.set_status_text(SharedString::from(format!(
                    "{} title(s) in My Watch List",
                    items.len()
                )));
            }
        });
    }

    {
        let ui_weak = ui.as_weak();
        let suggest_cache = suggest_cache.clone();
        let watchlist = watchlist.clone();
        let favorites = favorites.clone();
        let watchlist_file = watchlist_file.clone();
        ui.on_move_watchlist_candidate(move |index, delta| {
            let ui = ui_weak.clone();
            let watchlist = watchlist.clone();
            let suggest_cache = suggest_cache.clone();
            let favorites = favorites.clone();
            let watchlist_file = watchlist_file.clone();
            let dispatch_ui = ui.clone();
            spawn_persistence_job_visible(
                &dispatch_ui,
                "Could not save Watch List order",
                move || {
                    let result = mutate_collection_file(
                        &watchlist_file,
                        load_watchlist,
                        save_watchlist,
                        |items| move_watchlist_item(items, index as usize, delta),
                    );
                    let operation_error = result.as_ref().err().cloned();
                    dispatch_persistence_completion(
                        "Watch List order",
                        operation_error,
                        move || match result {
                            Ok(outcome) if outcome.changed => {
                                let Some(ui) = ui.upgrade() else { return };
                                *watchlist.lock().unwrap() = outcome.items.clone();
                                *suggest_cache.lock().unwrap() = outcome.items.clone();
                                publish_search_results(
                                    &ui,
                                    &outcome.items,
                                    "watchlist",
                                    false,
                                    &outcome.items,
                                    &favorites.lock().unwrap(),
                                );
                                ui.set_status_text(SharedString::from(
                                    outcome
                                        .warning
                                        .unwrap_or_else(|| "Watch List order saved".to_string()),
                                ));
                            }
                            Ok(_) => {}
                            Err(error) => {
                                if let Some(ui) = ui.upgrade() {
                                    ui.set_status_text(SharedString::from(error));
                                }
                            }
                        },
                    )
                },
            );
        });
    }

    {
        let ui_weak = ui.as_weak();
        let suggest_cache = suggest_cache.clone();
        let current = current_topic.clone();
        let watchlist = watchlist.clone();
        let favorites = favorites.clone();
        let watchlist_file = watchlist_file.clone();
        ui.on_toggle_watchlist_candidate(move |index| {
            let index = index as usize;
            let Some(item) = suggest_cache.lock().unwrap().get(index).cloned() else {
                return;
            };
            if item.media_type == "person" {
                return;
            }
            let ui = ui_weak.clone();
            let suggest_cache = suggest_cache.clone();
            let current = current.clone();
            let watchlist = watchlist.clone();
            let favorites = favorites.clone();
            let watchlist_file = watchlist_file.clone();
            let dispatch_ui = ui.clone();
            spawn_persistence_job_visible(
                &dispatch_ui,
                "Could not update My Watch List",
                move || {
                    let mut added = false;
                    let result = mutate_collection_file(
                        &watchlist_file,
                        load_watchlist,
                        save_watchlist,
                        |items| {
                            added = toggle_watchlist_item(items, &item);
                            true
                        },
                    );
                    let operation_error = result.as_ref().err().cloned();
                    dispatch_persistence_completion(
                        "Watch List update",
                        operation_error,
                        move || {
                            let outcome = match result {
                                Ok(result) => result,
                                Err(error) => {
                                    if let Some(ui) = ui.upgrade() {
                                        ui.set_status_text(SharedString::from(error));
                                    }
                                    return;
                                }
                            };
                            if !outcome.changed {
                                return;
                            }
                            let updated = outcome.items;
                            let warning = outcome.warning;
                            let Some(window) = ui.upgrade() else { return };
                            *watchlist.lock().unwrap() = updated.clone();
                            if let Some(warning) = warning.as_ref() {
                                window.set_status_text(SharedString::from(warning.clone()));
                            }
                            if current
                                .lock()
                                .unwrap()
                                .as_ref()
                                .is_some_and(|current_item| {
                                    same_collection_item(current_item, &item)
                                })
                            {
                                window.set_current_in_watchlist(added);
                            }
                            let is_watchlist =
                                window.get_results_title().as_str() == "My Watch List";
                            if !is_watchlist {
                                if !suggest_cache
                                    .lock()
                                    .unwrap()
                                    .get(index)
                                    .is_some_and(|visible| same_collection_item(visible, &item))
                                {
                                    return;
                                }
                                let candidates = window.get_candidates();
                                if let Some(mut candidate) = candidates.row_data(index) {
                                    candidate.in_watchlist = added;
                                    candidates.set_row_data(index, candidate);
                                }
                                if warning.is_none() {
                                    window.set_status_text(SharedString::from(if added {
                                        format!("Added {} to My Watch List", item.title)
                                    } else {
                                        format!("Removed {} from My Watch List", item.title)
                                    }));
                                }
                                return;
                            }
                            let visible = if is_watchlist {
                                *suggest_cache.lock().unwrap() = updated.clone();
                                updated.clone()
                            } else {
                                suggest_cache.lock().unwrap().clone()
                            };
                            publish_search_results(
                                &window,
                                &visible,
                                if is_watchlist { "watchlist" } else { "movie" },
                                false,
                                &updated,
                                &favorites.lock().unwrap(),
                            );
                            if warning.is_none() {
                                window.set_status_text(SharedString::from(if added {
                                    format!("Added {} to My Watch List", item.title)
                                } else {
                                    format!("Removed {} from My Watch List", item.title)
                                }));
                            }
                        },
                    )
                },
            );
        });
    }

    {
        let ui_weak = ui.as_weak();
        let current = current_topic.clone();
        let suggest_cache = suggest_cache.clone();
        let watchlist = watchlist.clone();
        let favorites = favorites.clone();
        let watchlist_file = watchlist_file.clone();
        ui.on_toggle_current_watchlist(move || {
            let Some(item) = current.lock().unwrap().clone() else {
                return;
            };
            if item.media_type == "person" {
                return;
            }
            let ui = ui_weak.clone();
            let suggest_cache = suggest_cache.clone();
            let current = current.clone();
            let watchlist = watchlist.clone();
            let favorites = favorites.clone();
            let watchlist_file = watchlist_file.clone();
            let dispatch_ui = ui.clone();
            if let Err(error) = spawn_persistence_job(move || {
                let mut added = false;
                let result = mutate_collection_file(
                    &watchlist_file,
                    load_watchlist,
                    save_watchlist,
                    |items| {
                        added = toggle_watchlist_item(items, &item);
                        true
                    },
                );
                let operation_error = result.as_ref().err().cloned();
                dispatch_persistence_completion("Watch List update", operation_error, move || {
                    let outcome = match result {
                        Ok(outcome) => outcome,
                        Err(error) => {
                            if let Some(ui) = ui.upgrade() {
                                ui.set_status_text(SharedString::from(error));
                            }
                            return;
                        }
                    };
                    if !outcome.changed {
                        return;
                    }
                    let updated = outcome.items;
                    let warning = outcome.warning;
                    let Some(window) = ui.upgrade() else { return };
                    *watchlist.lock().unwrap() = updated.clone();
                    if let Some(warning) = warning.as_ref() {
                        window.set_status_text(SharedString::from(warning.clone()));
                    }
                    let current = current.lock().unwrap();
                    if completion_matches_current_topic(current.as_ref(), &item) {
                        window.set_current_in_watchlist(added);
                    }
                    let is_watchlist = window.get_results_title().as_str() == "My Watch List";
                    let visible = if is_watchlist {
                        *suggest_cache.lock().unwrap() = updated.clone();
                        updated.clone()
                    } else {
                        suggest_cache.lock().unwrap().clone()
                    };
                    publish_search_results(
                        &window,
                        &visible,
                        if is_watchlist { "watchlist" } else { "movie" },
                        false,
                        &updated,
                        &favorites.lock().unwrap(),
                    );
                    if warning.is_none() {
                        window.set_status_text(SharedString::from(if added {
                            format!("Added {} to My Watch List", item.title)
                        } else {
                            format!("Removed {} from My Watch List", item.title)
                        }));
                    }
                })
            }) {
                eprintln!("error: {error}");
                if let Some(window) = dispatch_ui.upgrade() {
                    window.set_status_text(SharedString::from(error));
                }
            }
        });
    }

    {
        let ui_weak = ui.as_weak();
        let suggest_cache = suggest_cache.clone();
        let watchlist = watchlist.clone();
        let favorites = favorites.clone();
        let request_generation = request_generation.clone();
        ui.on_show_favorites(move || {
            request_generation.fetch_add(1, Ordering::SeqCst);
            let items = favorites.lock().unwrap().clone();
            *suggest_cache.lock().unwrap() = items.clone();
            if let Some(ui) = ui_weak.upgrade() {
                ui.set_query_text(SharedString::from(""));
                ui.set_search_mode(SharedString::from("person"));
                ui.set_results_title(SharedString::from("My Favorite People"));
                publish_search_results(
                    &ui,
                    &items,
                    "person",
                    false,
                    &watchlist.lock().unwrap(),
                    &items,
                );
                ui.set_status_text(SharedString::from(format!(
                    "{} person(s) in My Favorite People",
                    items.len()
                )));
            }
        });
    }

    {
        let ui_weak = ui.as_weak();
        let suggest_cache = suggest_cache.clone();
        let current = current_topic.clone();
        let watchlist = watchlist.clone();
        let favorites = favorites.clone();
        let favorites_file = favorites_file.clone();
        ui.on_toggle_favorites_candidate(move |index| {
            let Some(item) = suggest_cache.lock().unwrap().get(index as usize).cloned() else {
                return;
            };
            if item.media_type != "person" {
                return;
            }
            let ui = ui_weak.clone();
            let suggest_cache = suggest_cache.clone();
            let current = current.clone();
            let watchlist = watchlist.clone();
            let favorites = favorites.clone();
            let favorites_file = favorites_file.clone();
            let dispatch_ui = ui.clone();
            spawn_persistence_job_visible(
                &dispatch_ui,
                "Could not update Favorite People",
                move || {
                    let mut added = false;
                    let result = mutate_collection_file(
                        &favorites_file,
                        load_favorites,
                        save_favorites,
                        |items| {
                            added = toggle_favorite_item(items, &item);
                            true
                        },
                    );
                    let operation_error = result.as_ref().err().cloned();
                    dispatch_persistence_completion(
                        "Favorite People update",
                        operation_error,
                        move || {
                            let outcome = match result {
                                Ok(outcome) => outcome,
                                Err(error) => {
                                    if let Some(ui) = ui.upgrade() {
                                        ui.set_status_text(SharedString::from(error));
                                    }
                                    return;
                                }
                            };
                            if !outcome.changed {
                                return;
                            }
                            let updated = outcome.items;
                            let warning = outcome.warning;
                            let Some(window) = ui.upgrade() else { return };
                            *favorites.lock().unwrap() = updated.clone();
                            if let Some(warning) = warning.as_ref() {
                                window.set_status_text(SharedString::from(warning.clone()));
                            }
                            if current
                                .lock()
                                .unwrap()
                                .as_ref()
                                .is_some_and(|current_item| {
                                    same_collection_item(current_item, &item)
                                })
                            {
                                window.set_current_in_favorites(added);
                            }
                            let visible = if window.get_results_title().as_str()
                                == "My Favorite People"
                            {
                                *suggest_cache.lock().unwrap() = updated.clone();
                                updated.clone()
                            } else {
                                if !suggest_cache
                                    .lock()
                                    .unwrap()
                                    .get(index as usize)
                                    .is_some_and(|visible| same_collection_item(visible, &item))
                                {
                                    return;
                                }
                                let candidates = window.get_candidates();
                                if let Some(mut candidate) = candidates.row_data(index as usize) {
                                    candidate.in_favorites = added;
                                    candidates.set_row_data(index as usize, candidate);
                                }
                                if warning.is_none() {
                                    window.set_status_text(SharedString::from(if added {
                                        format!("Added {} to Favorite People", item.title)
                                    } else {
                                        format!("Removed {} from Favorite People", item.title)
                                    }));
                                }
                                return;
                            };
                            publish_search_results(
                                &window,
                                &visible,
                                "person",
                                false,
                                &watchlist.lock().unwrap(),
                                &updated,
                            );
                            if warning.is_none() {
                                window.set_status_text(SharedString::from(if added {
                                    format!("Added {} to Favorite People", item.title)
                                } else {
                                    format!("Removed {} from Favorite People", item.title)
                                }));
                            }
                        },
                    )
                },
            );
        });
    }

    {
        let ui_weak = ui.as_weak();
        let suggest_cache = suggest_cache.clone();
        let current = current_topic.clone();
        let watchlist = watchlist.clone();
        let favorites = favorites.clone();
        let favorites_file = favorites_file.clone();
        ui.on_toggle_current_favorites(move || {
            let Some(item) = current.lock().unwrap().clone() else {
                return;
            };
            if item.media_type != "person" {
                return;
            }
            let ui = ui_weak.clone();
            let suggest_cache = suggest_cache.clone();
            let current = current.clone();
            let watchlist = watchlist.clone();
            let favorites = favorites.clone();
            let favorites_file = favorites_file.clone();
            let dispatch_ui = ui.clone();
            spawn_persistence_job_visible(
                &dispatch_ui,
                "Could not update Favorite People",
                move || {
                    let mut added = false;
                    let result = mutate_collection_file(
                        &favorites_file,
                        load_favorites,
                        save_favorites,
                        |items| {
                            added = toggle_favorite_item(items, &item);
                            true
                        },
                    );
                    let operation_error = result.as_ref().err().cloned();
                    dispatch_persistence_completion(
                        "Favorite People update",
                        operation_error,
                        move || {
                            let outcome = match result {
                                Ok(outcome) => outcome,
                                Err(error) => {
                                    if let Some(ui) = ui.upgrade() {
                                        ui.set_status_text(SharedString::from(error));
                                    }
                                    return;
                                }
                            };
                            if !outcome.changed {
                                return;
                            }
                            let updated = outcome.items;
                            let warning = outcome.warning;
                            let Some(window) = ui.upgrade() else { return };
                            *favorites.lock().unwrap() = updated.clone();
                            if let Some(warning) = warning.as_ref() {
                                window.set_status_text(SharedString::from(warning.clone()));
                            }
                            let current = current.lock().unwrap();
                            if completion_matches_current_topic(current.as_ref(), &item) {
                                window.set_current_in_favorites(added);
                            }
                            let visible =
                                if window.get_results_title().as_str() == "My Favorite People" {
                                    *suggest_cache.lock().unwrap() = updated.clone();
                                    updated.clone()
                                } else {
                                    suggest_cache.lock().unwrap().clone()
                                };
                            publish_search_results(
                                &window,
                                &visible,
                                "person",
                                false,
                                &watchlist.lock().unwrap(),
                                &updated,
                            );
                            if warning.is_none() {
                                window.set_status_text(SharedString::from(if added {
                                    format!("Added {} to Favorite People", item.title)
                                } else {
                                    format!("Removed {} from Favorite People", item.title)
                                }));
                            }
                        },
                    )
                },
            );
        });
    }

    {
        let ui_weak = ui.as_weak();
        // Keyring IPC runs on a worker thread: a slow or unreachable secret
        // service must not stall the UI event loop.
        ui.on_save_tmdb_key(move |key| {
            let key = key.to_string();
            let ui_save = ui_weak.clone();
            // Sequence assigned at click time; the worker drops the operation
            // if a newer credential action superseded it.
            let op_seq = CREDENTIAL_OP_SEQ.fetch_add(1, Ordering::SeqCst) + 1;
            let queued = spawn_worker_job(None, move || {
                // Serialize credential mutations and drop stale ones: only
                // the most recent user action may reach the keyring.
                let _credential_order = CREDENTIAL_OP_LOCK
                    .lock()
                    .unwrap_or_else(|error| error.into_inner());
                if CREDENTIAL_OP_SEQ.load(Ordering::SeqCst) != op_seq {
                    return;
                }
                // This operation executed: it owns the UI publication until
                // a newer admitted action takes over.
                CREDENTIAL_OP_LATEST.store(op_seq, Ordering::SeqCst);
                match save_tmdb_api_key(&key) {
                    Ok(()) => {
                        // Cached results are credential-independent: the API
                        // key authenticates requests, it does not change the
                        // data. So no cache clearing or request-generation
                        // bump is needed here — in-flight searches stay valid
                        // and publish normally. Only the credential slot is
                        // invalidated (inside save_tmdb_api_key).
                        // Publish gate: a newer ADMITTED credential action
                        // owns the UI state; a rejected newer click never
                        // stores its sequence, so this publish survives.
                        if CREDENTIAL_OP_LATEST.load(Ordering::SeqCst) != op_seq {
                            return;
                        }
                        invoke_event_loop_or_report("TMDB credential save", move || {
                            if CREDENTIAL_OP_LATEST.load(Ordering::SeqCst) != op_seq {
                                return;
                            }
                            if let Some(ui) = ui_save.upgrade() {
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
                        });
                    }
                    Err(e) => {
                        if CREDENTIAL_OP_LATEST.load(Ordering::SeqCst) != op_seq {
                            return;
                        }
                        invoke_event_loop_or_report("TMDB credential save", move || {
                            if CREDENTIAL_OP_LATEST.load(Ordering::SeqCst) != op_seq {
                                return;
                            }
                            if let Some(ui) = ui_save.upgrade() {
                                ui.set_tmdb_settings_status(SharedString::from(&e));
                                ui.set_status_text(SharedString::from(&e));
                            }
                        });
                    }
                }
            });
            if !queued && let Some(ui) = ui_weak.upgrade() {
                ui.set_tmdb_settings_status(SharedString::from(
                    "Could not save the credential: the background work queue is full. Try again.",
                ));
            }
        });
    }

    {
        let ui_weak = ui.as_weak();
        // Keyring IPC runs on a worker thread: a slow or unreachable secret
        // service must not stall the UI event loop.
        ui.on_clear_tmdb_key(move || {
            let ui_clear = ui_weak.clone();
            // Sequence assigned at click time; the worker drops the operation
            // if a newer credential action superseded it.
            let op_seq = CREDENTIAL_OP_SEQ.fetch_add(1, Ordering::SeqCst) + 1;
            let queued = spawn_worker_job(None, move || {
                // Serialize credential mutations and drop stale ones: only
                // the most recent user action may reach the keyring. The
                // lock is released before resolving the configured state:
                // tmdb_api_key takes the same lock itself (std Mutex is not
                // reentrant), and operations queue their publishes in order,
                // so the final UI state always reflects the newest action.
                let mutation = {
                    let _credential_order =
                        CREDENTIAL_OP_LOCK.lock().unwrap_or_else(|error| error.into_inner());
                    if CREDENTIAL_OP_SEQ.load(Ordering::SeqCst) != op_seq {
                        return;
                    }
                    // This operation executed: it owns the UI publication
                    // until a newer admitted action takes over.
                    CREDENTIAL_OP_LATEST.store(op_seq, Ordering::SeqCst);
                    clear_tmdb_api_key()
                };
                match mutation {
                    Ok(()) => {
                        // Cached results are credential-independent: the API
                        // key authenticates requests, it does not change the
                        // data. So no cache clearing or request-generation
                        // bump is needed here — in-flight searches stay valid
                        // and publish normally. Only the credential slot is
                        // invalidated (inside clear_tmdb_api_key).
                        // Revocation barrier: wait for requests that
                        // snapshotted an earlier key to finish transmitting
                        // before reporting success, so a cleared credential
                        // cannot be sent by an older in-flight request.
                        wait_credential_readers_drained();
                        // Publish gate: a newer ADMITTED credential action
                        // owns the UI state; a rejected newer click never
                        // stores its sequence, so this publish survives.
                        // Checked before the resolve so a superseded
                        // operation skips the keyring read entirely.
                        if CREDENTIAL_OP_LATEST.load(Ordering::SeqCst) != op_seq {
                            return;
                        }
                        // Resolve the configured state on the worker thread;
                        // the credential cache was just invalidated, so this
                        // performs the authoritative keyring read off the UI.
                        let configured = tmdb_api_key().is_ok();
                        invoke_event_loop_or_report("TMDB credential clear", move || {
                            if CREDENTIAL_OP_LATEST.load(Ordering::SeqCst) != op_seq {
                                return;
                            }
                            if let Some(ui) = ui_clear.upgrade() {
                                ui.set_tmdb_key_input(SharedString::from(""));
                                ui.set_tmdb_configured(configured);
                                ui.set_loading(false);
                                ui.set_tmdb_settings_status(SharedString::from(
                                    "Saved credential removed from the system keyring.",
                                ));
                                ui.set_status_text(SharedString::from(
                                    "Saved TMDB credential removed from the system keyring",
                                ));
                            }
                        });
                    }
                    Err(e) => {
                        if CREDENTIAL_OP_LATEST.load(Ordering::SeqCst) != op_seq {
                            return;
                        }
                        invoke_event_loop_or_report("TMDB credential clear", move || {
                            if CREDENTIAL_OP_LATEST.load(Ordering::SeqCst) != op_seq {
                                return;
                            }
                            if let Some(ui) = ui_clear.upgrade() {
                                ui.set_tmdb_settings_status(SharedString::from(&e));
                                ui.set_status_text(SharedString::from(&e));
                            }
                        });
                    }
                }
            });
            if !queued
                && let Some(ui) = ui_weak.upgrade()
            {
                ui.set_tmdb_settings_status(SharedString::from(
                    "Could not remove the credential: the background work queue is full. Try again.",
                ));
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
            ui.set_font_scale(1.25);
            ui.set_font_scale_label(SharedString::from("125%"));
            ui.set_status_text(SharedString::from("Font size reset to 125%"));
        });
    }

    ui.on_quit(|| {
        slint::quit_event_loop().expect("failed to quit Slint event loop");
    });

    ui.run()?;
    let persistence_shutdown = flush_persistence_jobs();
    let settings = UserSettings {
        font_scale: ui.get_font_scale() as f64,
        left_panel_width: ui.get_left_panel_width() as f64,
    };
    let settings_result = if save_settings_on_exit {
        save_settings(&settings_file, &settings)
    } else {
        Ok(())
    };
    match (persistence_shutdown, settings_result) {
        (Ok(()), Ok(())) => Ok(()),
        (Err(persistence), Err(settings)) => {
            Err(std::io::Error::other(format!("{persistence}; {settings}")).into())
        }
        (Err(error), Ok(())) | (Ok(()), Err(error)) => Err(std::io::Error::other(error).into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn settings_round_trip_preserves_layout_preferences() {
        let dir = std::env::temp_dir().join(format!(
            "movie-grader-settings-test-{}-{}",
            std::process::id(),
            std::thread::current().name().unwrap_or("test")
        ));
        let path = dir.join("settings.json");
        let expected = UserSettings {
            font_scale: 1.25,
            left_panel_width: 420.0,
        };
        save_settings(&path, &expected).unwrap();
        assert_eq!(load_settings(&path).unwrap().unwrap(), expected);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn bounded_file_reads_reject_oversized_files() {
        let path = std::env::temp_dir().join(format!(
            "movie-grader-bounded-file-test-{}-{}.bin",
            std::process::id(),
            std::thread::current().name().unwrap_or("test")
        ));
        std::fs::write(&path, vec![0; 17]).unwrap();
        assert!(read_file_bounded(&path, 16).is_err());
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn settings_clamps_corrupt_layout_preferences() {
        let path = std::env::temp_dir().join(format!(
            "movie-grader-settings-clamp-test-{}-{}.json",
            std::process::id(),
            std::thread::current().name().unwrap_or("test")
        ));
        std::fs::write(&path, br#"{"font_scale":9.0,"left_panel_width":500000.0}"#).unwrap();
        let loaded = load_settings(&path).unwrap().unwrap();
        assert_eq!(loaded.font_scale, 1.8);
        assert_eq!(loaded.left_panel_width, 20_000.0);
        std::fs::remove_file(path).unwrap();
    }

    #[test]
    fn corrupt_settings_are_reported_without_changing_the_file() {
        let path = std::env::temp_dir().join(format!(
            "movie-grader-corrupt-settings-{}-{}.json",
            std::process::id(),
            std::thread::current().name().unwrap_or("test")
        ));
        let original = br#"{"font_scale":"broken""#;
        std::fs::write(&path, original).unwrap();
        assert!(load_settings(&path).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), original);
        std::fs::remove_file(path).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn persistence_directories_files_and_locks_are_private_and_reject_symlinks() {
        use std::os::unix::fs::{PermissionsExt, symlink};

        let dir = std::env::temp_dir().join(format!(
            "movie-grader-private-persistence-{}-{}",
            std::process::id(),
            std::thread::current().name().unwrap_or("test")
        ));
        let path = dir.join("watchlist.json");
        save_watchlist(&path, &[]).unwrap();
        assert_eq!(
            std::fs::metadata(&dir).unwrap().permissions().mode() & 0o777,
            0o700
        );
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o777,
            0o600
        );

        let existing_lock = dir.join("existing.lock");
        std::fs::write(&existing_lock, b"keep").unwrap();
        drop(open_lock_file(&existing_lock).unwrap());
        assert_eq!(std::fs::read(&existing_lock).unwrap(), b"keep");

        let lock = dir.join("linked.lock");
        let target = dir.join("target");
        std::fs::write(&target, b"safe").unwrap();
        symlink(&target, &lock).unwrap();
        assert!(open_lock_file(&lock).is_err());
        assert_eq!(std::fs::read(&target).unwrap(), b"safe");
        let redirected = dir.join("redirected");
        std::fs::create_dir(&redirected).unwrap();
        std::fs::set_permissions(&redirected, std::fs::Permissions::from_mode(0o755)).unwrap();
        let linked_parent = dir.join("linked-parent");
        symlink(&redirected, &linked_parent).unwrap();
        assert!(save_watchlist(&linked_parent.join("watchlist.json"), &[]).is_err());
        assert!(!redirected.join("watchlist.json").exists());
        assert_eq!(
            std::fs::metadata(&redirected).unwrap().permissions().mode() & 0o777,
            0o755
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn disk_image_cache_evicts_oldest_files_to_a_size_bound() {
        let dir = std::env::temp_dir().join(format!(
            "movie-grader-cache-eviction-{}-{}",
            std::process::id(),
            std::thread::current().name().unwrap_or("test")
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let first = dir.join("first.jpg");
        let second = dir.join("second.jpg");
        std::fs::write(&first, vec![1; 6]).unwrap();
        std::thread::sleep(Duration::from_millis(10));
        std::fs::write(&second, vec![2; 6]).unwrap();
        let report = prune_image_cache(&dir, 6, 10, Duration::from_secs(3600)).unwrap();
        assert_eq!(report.removed_bytes, 6);
        assert!(report.failures.is_empty());
        assert!(!first.exists());
        assert!(second.exists());
        std::fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn image_cache_pruning_continues_after_a_removal_failure() {
        let dir = std::env::temp_dir().join(format!(
            "movie-grader-prune-failure-{}-{}",
            std::process::id(),
            CACHE_WRITE_COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        let first = dir.join("a.jpg");
        let second = dir.join("b.jpg");
        std::fs::write(&first, vec![1; 6]).unwrap();
        std::thread::sleep(Duration::from_millis(10));
        std::fs::write(&second, vec![2; 6]).unwrap();
        let report = prune_image_cache_with(&dir, 0, 0, Duration::from_secs(3600), |path| {
            if path == first {
                Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied))
            } else {
                std::fs::remove_file(path)
            }
        })
        .unwrap();
        assert_eq!(report.failures.len(), 1);
        assert!(first.exists());
        assert!(!second.exists());
        assert_eq!(report.removed_bytes, 6);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[test]
    fn image_cache_enforces_limit_after_each_added_file() {
        let dir = std::env::temp_dir().join(format!(
            "movie-grader-prune-one-at-a-time-{}-{}",
            std::process::id(),
            CACHE_WRITE_COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        std::fs::create_dir_all(&dir).unwrap();
        for index in 0..4 {
            std::fs::write(dir.join(format!("{index}.jpg")), vec![index; 4]).unwrap();
            std::thread::sleep(Duration::from_millis(2));
            report_cache_prune(prune_image_cache(&dir, 4, 1, Duration::from_secs(3600)));
            assert_eq!(std::fs::read_dir(&dir).unwrap().count(), 1);
        }
        std::fs::remove_dir_all(dir).unwrap();
    }
    #[test]
    fn watchlist_round_trips_and_deduplicates_titles() {
        let item = SuggestItem {
            id: "tt1375666".into(),
            title: "Inception".into(),
            year: "2010".into(),
            actors: "Leonardo DiCaprio".into(),
            media_type: "movie".into(),
            ranked: true,
        };
        let mut first = vec![];
        assert!(toggle_watchlist_item(&mut first, &item));
        assert!(watchlist_contains(&first, &item));
        assert!(!toggle_watchlist_item(&mut first, &item));
        assert!(first.is_empty());

        let path = std::env::temp_dir().join(format!(
            "movie-grader-watchlist-test-{}-{}",
            std::process::id(),
            std::thread::current().name().unwrap_or("test")
        ));
        save_watchlist(&path.join("watchlist.json"), &[item.clone(), item.clone()]).unwrap();
        let loaded = load_watchlist(&path.join("watchlist.json")).unwrap();
        assert_eq!(loaded, vec![item]);
        std::fs::remove_dir_all(path).unwrap();
    }
    #[test]
    fn watchlist_adds_new_items_first_and_reorders() {
        let first = SuggestItem {
            id: "tt001".into(),
            title: "First".into(),
            year: "2020".into(),
            actors: String::new(),
            media_type: "movie".into(),
            ranked: true,
        };
        let second = SuggestItem {
            id: "tt002".into(),
            title: "Second".into(),
            year: "2021".into(),
            actors: String::new(),
            media_type: "movie".into(),
            ranked: true,
        };
        let mut items = vec![first.clone()];
        assert!(toggle_watchlist_item(&mut items, &second));
        assert_eq!(items[0].id, second.id);
        assert!(!items[0].ranked);
        assert!(items[1].ranked);
        assert!(move_watchlist_item(&mut items, 0, 1));
        assert_eq!(items, vec![first.clone(), second.clone()]);
        assert!(!move_watchlist_item(&mut items, 1, 1));
    }

    #[test]
    fn favorites_round_trip_and_keep_only_people() {
        let person = SuggestItem {
            id: "525".into(),
            title: "Christopher Nolan".into(),
            year: String::new(),
            actors: "Directing".into(),
            media_type: "person".into(),
            ranked: true,
        };
        let title = SuggestItem {
            id: "tt1375666".into(),
            title: "Inception".into(),
            year: "2010".into(),
            actors: "Leonardo DiCaprio".into(),
            media_type: "movie".into(),
            ranked: true,
        };
        let mut items = vec![];
        assert!(toggle_favorite_item(&mut items, &person));
        assert!(favorites_contains(&items, &person));
        assert!(!favorites_contains(&items, &title));

        let path = std::env::temp_dir().join(format!(
            "movie-grader-favorites-test-{}-{}",
            std::process::id(),
            std::thread::current().name().unwrap_or("test")
        ));
        save_favorites(
            &path.join("favorites.json"),
            &[person.clone(), person.clone(), title],
        )
        .unwrap();
        let loaded = load_favorites(&path.join("favorites.json")).unwrap();
        assert_eq!(loaded, vec![person]);
        std::fs::remove_dir_all(path).unwrap();
    }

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
        let mut person = PersonFilmography {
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
            ready_rows: Vec::new(),
        };
        person.ready_rows = prepare_filmography(&person);
        let rows = ui_filmography(&person);
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0].title, "Movie (2024)");
        assert_eq!(rows[0].tmdb_id, "2");
        assert_eq!(rows[1].title, "Directed Movie (2015)");
        assert_eq!(rows[2].title, "Older Movie (1998)");
        assert_eq!(rows[0].detail, "Lead · Acting · 7.5");
    }

    #[test]
    fn stale_worker_jobs_are_cancelled_before_starting() {
        let ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let generation = Arc::new(AtomicU64::new(2));
        let ran_in_job = ran.clone();
        assert!(spawn_worker_job(Some((generation, 1)), move || {
            ran_in_job.store(true, Ordering::SeqCst);
        }));
        std::thread::sleep(Duration::from_millis(50));
        assert!(!ran.load(Ordering::SeqCst));
    }

    #[test]
    fn worker_queue_full_is_reported_without_running_job() {
        let (sender, _receiver) = mpsc::sync_channel::<QueuedJob>(0);
        let ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let ran_in_job = ran.clone();
        assert!(!enqueue_worker_job(&sender, None, move || {
            ran_in_job.store(true, Ordering::SeqCst);
        }));
        assert!(!ran.load(Ordering::SeqCst));
    }

    #[test]
    fn committed_collection_survives_unlock_error_without_duplicate_toggle() {
        let item = SuggestItem {
            id: "tt001".into(),
            title: "Title".into(),
            year: String::new(),
            actors: String::new(),
            media_type: "movie".into(),
            ranked: true,
        };
        let outcome = finish_collection_mutation(
            vec![item.clone()],
            true,
            None,
            Err(std::io::Error::from(std::io::ErrorKind::PermissionDenied)),
        )
        .unwrap();
        assert_eq!(outcome.items, vec![item]);
        assert!(outcome.changed);
        assert!(outcome.warning.unwrap().contains("Collection saved"));
    }

    #[test]
    fn metadata_cache_keeps_gallery_urls_for_resumption() {
        let filmography = PersonFilmography {
            name: "Person".to_string(),
            department: String::new(),
            biography: String::new(),
            cast: Vec::new(),
            directed: Vec::new(),
            images: vec!["https://example.invalid/image.jpg".to_string()],
            ready_rows: Vec::new(),
        };
        let mut cache = BoundedCache::new(2);
        cache.insert(
            "person:1",
            CachedTopic::Person {
                filmography: filmography.clone(),
                revision: 1,
            },
        );
        // The cached entry keeps the gallery image URLs, so reopening the
        // topic can resume the gallery from the on-disk cache even if a
        // previous gallery download was cancelled.
        let cached = cache.get_cloned(&"person:1").unwrap();
        match &cached {
            CachedTopic::Person { filmography, .. } => {
                assert_eq!(filmography.images.len(), 1);
            }
            CachedTopic::Title { .. } => unreachable!(),
        }
        // A stale (lower-revision) entry cannot replace the newer metadata.
        let stale = CachedTopic::Person {
            filmography: PersonFilmography {
                name: "Stale".to_string(),
                ..filmography.clone()
            },
            revision: 0,
        };
        let merged = merge_cached_topic(cached, stale);
        match merged {
            CachedTopic::Person {
                filmography,
                revision,
            } => {
                assert_eq!(revision, 1);
                assert_eq!(filmography.name, "Person");
            }
            CachedTopic::Title { .. } => unreachable!(),
        }
    }
    #[test]
    fn stale_topic_completion_does_not_update_current_heart() {
        let completed = SuggestItem {
            id: "tt-old".into(),
            title: "Old".into(),
            year: String::new(),
            actors: String::new(),
            media_type: "movie".into(),
            ranked: true,
        };
        let current = SuggestItem {
            id: "tt-new".into(),
            title: "New".into(),
            ..completed.clone()
        };
        assert!(!completion_matches_current_topic(
            Some(&current),
            &completed
        ));
        assert!(completion_matches_current_topic(
            Some(&completed),
            &completed
        ));
    }

    #[test]
    fn partial_gallery_result_is_resumable() {
        let result = GalleryDownloadResult {
            images: Arc::from([]),
            complete: false,
            requested: 2,
            succeeded: 1,
        };
        assert!(!result.complete);
        assert!(result.resumable());
    }

    #[test]
    fn older_topic_request_cannot_downgrade_newer_entry() {
        let filmography = |name: &str| PersonFilmography {
            name: name.into(),
            department: String::new(),
            biography: String::new(),
            cast: Vec::new(),
            directed: Vec::new(),
            images: Vec::new(),
            ready_rows: Vec::new(),
        };
        let newer = CachedTopic::Person {
            filmography: filmography("Newer"),
            revision: 8,
        };
        let older = CachedTopic::Person {
            filmography: filmography("Older"),
            revision: 7,
        };
        let merged = merge_cached_topic(newer, older);
        assert_eq!(cached_topic_revision(&merged), 8);
        match merged {
            CachedTopic::Person { filmography, .. } => assert_eq!(filmography.name, "Newer"),
            CachedTopic::Title { .. } => unreachable!(),
        }
    }

    #[test]
    fn persistence_queue_is_bounded_and_reports_job_errors() {
        let queue = PersistenceQueue::new(1);
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        queue
            .enqueue(move || {
                started_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                Ok(())
            })
            .unwrap();
        started_rx.recv().unwrap();
        queue.enqueue(|| Err("forced save failure".into())).unwrap();
        assert!(queue.enqueue(|| Ok(())).unwrap_err().contains("full"));
        release_tx.send(()).unwrap();
        let error = queue.flush(Duration::from_secs(2)).unwrap_err();
        assert!(error.contains("forced save failure"));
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
        write_cache_atomically(&path, b"replacement").unwrap();
        assert_eq!(std::fs::read(&path).unwrap(), b"replacement");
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
    fn imdb_search_query_uses_full_title_text_search() {
        let query = imdb_search_query();
        assert!(query.contains("titleTextConstraint:{searchTerm:$query}"));
        assert!(query.contains("first:$first"));
        assert!(query.contains("sortBy:POPULARITY"));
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
    fn merged_search_puts_relevant_matches_first_and_dedupes() {
        let item = |id: &str, title: &str| SuggestItem {
            id: id.to_string(),
            title: title.to_string(),
            year: String::new(),
            actors: String::new(),
            media_type: "movie".to_string(),
            ranked: true,
        };
        // Suggest (query-relevant) matches come first; GraphQL-only additions
        // are appended; duplicates by id keep the first (relevant) copy.
        let relevant = vec![item("tt1", "Dependent"), item("tt2", "Dependent's Day")];
        let popular = vec![
            item("tt2", "Dependent's Day"),
            item("tt3", "Other Popular One"),
        ];
        let merged = merge_search_items(relevant, popular);
        assert_eq!(merged.len(), 3);
        assert_eq!(merged[0].id, "tt1");
        assert_eq!(merged[1].id, "tt2");
        assert_eq!(merged[2].id, "tt3");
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
                ranked: true,
            },
            SuggestItem {
                id: "tt2".to_string(),
                title: "tt2".to_string(),
                year: String::new(),
                actors: String::new(),
                media_type: "tvSeries".to_string(),
                ranked: true,
            },
            SuggestItem {
                id: "tt3".to_string(),
                title: "tt3".to_string(),
                year: String::new(),
                actors: String::new(),
                media_type: "tvMiniSeries".to_string(),
                ranked: true,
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
            ready_rows: Vec::new(),
        };
        let out = format_filmography(&f);
        assert!(out.contains("Christopher Nolan — Directing"));
        assert!(out.contains("Oppenheimer (2023) as Voice — 8.1"));
        assert!(out.contains("Directing:"));
        assert!(out.contains("Inception (2010) — Directed — 8.8"));
    }
}
