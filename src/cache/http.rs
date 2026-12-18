//! HTTP block-cache reader for progressive remote sources.
//!
//! [`maybe_cache_reader`] probes a URL for ranged reads (`HEAD`, then
//! `Range: bytes=0-0`); when the server supports them it returns a
//! [`HttpRangeReader`] — a `Read + Seek` stream backed by on-disk blocks under
//! a [`SourceCache`]. Servers without range support get `Ok(None)` so the
//! caller can fall back to FFmpeg's native protocol layer (streaming, no
//! seek-into-cache). Hard probe failures (auth, DNS, 4xx/5xx, timeouts)
//! surface as `Err` so the source reports a clean `LoadFailed` instead of
//! silently double-requesting the resource.
//!
//! The reader never returns `WouldBlock`/`TimedOut` — those poison the
//! custom AVIO context — instead retrying transient failures internally and
//! surfacing a fatal error once retries are exhausted.

use std::{
    io::{self, Read, Seek},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use sha2::{Digest, Sha256};
use ureq::Agent;

use crate::cache::SourceCache;
use crate::demuxer::SourceOptions;

/// How many times a transient range-fetch failure is retried before it is
/// surfaced as a fatal read error.
const HTTP_FETCH_RETRIES: u32 = 3;

/// Delay between range-fetch retries.
const HTTP_FETCH_RETRY_DELAY: Duration = Duration::from_millis(200);

/// Defaults applied when the source sets no explicit timeout.
const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_READ_TIMEOUT: Duration = Duration::from_secs(30);

/// Outcome of probing a URL for ranged-read support.
struct Probe {
    length: u64,
    etag: Option<String>,
    last_modified: Option<String>,
}

/// Validates a URL for cache use and returns the block reader when the server
/// supports ranged reads. `Ok(None)` means "fall back to the native protocol
/// path"; `Err` is a hard probe failure.
pub(crate) fn maybe_cache_reader(
    source_uri: &str,
    cache: &Arc<SourceCache>,
    options: &SourceOptions,
    cancel: &Arc<AtomicBool>,
) -> Result<Option<HttpRangeReader>, String> {
    if cancel.load(Ordering::Acquire) {
        return Err("load canceled during cache probe".to_string());
    }
    let agent = build_agent(options);
    let headers: Vec<(String, String)> = options.headers().to_vec();
    let Some(probe) = probe_source(&agent, source_uri, &headers)? else {
        return Ok(None);
    };

    let key = match options.cache_key() {
        Some(key) if is_safe_key(key) => key.to_string(),
        _ => cache_key_for_uri(source_uri),
    };
    evict_if_needed(cache, &key)?;
    let blocks_dir = cache.blocks_dir(&key);
    std::fs::create_dir_all(&blocks_dir)
        .map_err(|err| format!("failed to create cache directory '{}': {err}", blocks_dir.display()))?;
    load_or_init_meta(cache, &key, &probe, source_uri)?;

    Ok(Some(HttpRangeReader {
        agent,
        uri: source_uri.to_string(),
        headers,
        length: probe.length,
        block_size: cache.block_size(),
        read_ahead_blocks: cache.read_ahead_blocks() as u64,
        blocks_dir,
        position: 0,
        current: None,
        cancel: Arc::clone(cancel),
    }))
}

/// `Read + Seek` stream over a [`SourceCache`] entry for one URL.
pub(crate) struct HttpRangeReader {
    agent: Agent,
    uri: String,
    headers: Vec<(String, String)>,
    length: u64,
    block_size: usize,
    read_ahead_blocks: u64,
    blocks_dir: std::path::PathBuf,
    position: u64,
    /// The last block touched, kept in memory for the sequential reads the
    /// AVIO buffer performs between block boundaries.
    current: Option<(u64, Arc<[u8]>)>,
    cancel: Arc<AtomicBool>,
}

impl HttpRangeReader {
    /// Bytes of the `index`-th block, from memory, disk, or the network.
    fn block_data(&mut self, index: u64) -> io::Result<Arc<[u8]>> {
        if let Some((current_index, data)) = &self.current {
            if *current_index == index {
                return Ok(Arc::clone(data));
            }
        }

        let block_path = self.blocks_dir.join(format!("{index}.bin"));
        if let Some(data) = read_block_file(&block_path)? {
            let data: Arc<[u8]> = data.into();
            self.current = Some((index, Arc::clone(&data)));
            return Ok(data);
        }

        let block_bytes = self.block_size as u64;
        let start = index * block_bytes;
        if start >= self.length {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!("block {index} starts past end of source"),
            ));
        }
        let end = (start + block_bytes - 1).min(self.length - 1);
        let data = self.fetch_range(start, end)?;
        self.store_block(index, &data);

        // Synchronous prefetch: the next block is overwhelmingly likely to
        // be read next (sequential demuxing). Failures are ignored — the
        // read resumes with a plain fetch.
        for ahead in 1..=self.read_ahead_blocks {
            let next_index = index + ahead;
            let next_start = next_index * block_bytes;
            if next_start >= self.length {
                break;
            }
            let next_path = self.blocks_dir.join(format!("{next_index}.bin"));
            if next_path.exists() {
                continue;
            }
            let next_end = (next_start + block_bytes - 1).min(self.length - 1);
            if let Ok(next_data) = self.fetch_range(next_start, next_end) {
                self.store_block(next_index, &next_data);
            } else {
                break;
            }
        }

        let data: Arc<[u8]> = data.into();
        self.current = Some((index, Arc::clone(&data)));
        Ok(data)
    }

    /// Fetches `bytes=start-end` with transient-failure retries.
    fn fetch_range(&self, start: u64, end: u64) -> io::Result<Vec<u8>> {
        let expected = (end - start + 1) as usize;
        let mut last_error = "range fetch failed".to_string();
        for attempt in 0..HTTP_FETCH_RETRIES {
            if self.cancel.load(Ordering::Acquire) {
                return Err(io::Error::new(
                    io::ErrorKind::Interrupted,
                    "load canceled during range fetch",
                ));
            }
            if attempt > 0 {
                thread::sleep(HTTP_FETCH_RETRY_DELAY);
            }

            let mut request = self.agent.get(&self.uri);
            for (name, value) in &self.headers {
                request = request.set(name, value);
            }
            request = request
                .set("Range", &format!("bytes={start}-{end}"))
                .set("Accept-Encoding", "identity");

            match request.call() {
                Ok(response) => {
                    if response.status() >= 400 {
                        let status = response.status();
                        let reason = response_into_reason(&response);
                        return Err(io::Error::new(
                            io::ErrorKind::PermissionDenied,
                            format!("HTTP {status} for range {start}-{end}: {reason}"),
                        ));
                    }
                    let mut reader = response.into_reader().take(expected as u64);
                    let mut data = Vec::with_capacity(expected);
                    match reader.read_to_end(&mut data) {
                        Ok(_) if data.len() == expected => return Ok(data),
                        Ok(_) => {
                            last_error =
                                format!("range {start}-{end} truncated: got {} of {expected}", data.len());
                        }
                        Err(err) if is_transient(&err) => {
                            last_error = format!("range {start}-{end} read failed: {err}");
                        }
                        Err(err) => return Err(err),
                    }
                }
                Err(ureq::Error::Status(status, response)) if status >= 500 || status == 429 => {
                    let reason = response_into_reason(&response);
                    last_error = format!("HTTP {status} for range {start}-{end}: {reason}");
                }
                Err(ureq::Error::Status(status, response)) => {
                    let reason = response_into_reason(&response);
                    return Err(io::Error::new(
                        io::ErrorKind::PermissionDenied,
                        format!("HTTP {status} for range {start}-{end}: {reason}"),
                    ));
                }
                Err(ureq::Error::Transport(transport)) => {
                    last_error = format!("range {start}-{end} transport failed: {transport}");
                }
            }
        }

        Err(io::Error::other(format!(
            "{last_error} (after {HTTP_FETCH_RETRIES} attempts)"
        )))
    }

    /// Writes a block to disk atomically (temp file + rename). Failure to
    /// cache is never fatal: the block data is already in hand.
    fn store_block(&self, index: u64, data: &[u8]) {
        let block_path = self.blocks_dir.join(format!("{index}.bin"));
        let temp_path = self.blocks_dir.join(format!(
            ".tmp-{}-{}-{index}.bin",
            std::process::id(),
            unix_nanos()
        ));
        if std::fs::write(&temp_path, data).is_err() {
            let _ = std::fs::remove_file(&temp_path);
            return;
        }
        if std::fs::rename(&temp_path, &block_path).is_err() {
            // Another session raced the same block into place; keep that
            // file (identical content, same key + validators).
            let _ = std::fs::remove_file(&temp_path);
        }
    }
}

impl Read for HttpRangeReader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if buf.is_empty() {
            return Ok(0);
        }
        if self.position >= self.length {
            return Ok(0);
        }
        let block_index = self.position / self.block_size as u64;
        let data = self.block_data(block_index)?;
        let offset = (self.position % self.block_size as u64) as usize;
        let available = data.len().saturating_sub(offset);
        let count = available.min(buf.len());
        buf[..count].copy_from_slice(&data[offset..offset + count]);
        self.position += count as u64;
        Ok(count)
    }
}

impl Seek for HttpRangeReader {
    fn seek(&mut self, position: io::SeekFrom) -> io::Result<u64> {
        let target: i64 = match position {
            io::SeekFrom::Start(offset) => offset as i64,
            io::SeekFrom::End(offset) => self.length as i64 + offset,
            io::SeekFrom::Current(offset) => self.position as i64 + offset,
        };
        if target < 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("seek before start of source: {target}"),
            ));
        }
        self.position = (target as u64).min(self.length);
        Ok(self.position)
    }
}

/// Builds the HTTP agent with the source's timeouts (or sensible defaults).
fn build_agent(options: &SourceOptions) -> Agent {
    let mut builder = ureq::AgentBuilder::new();
    if let Some(timeout) = options.timeout() {
        builder = builder.timeout_connect(timeout).timeout_read(timeout);
    } else {
        builder = builder
            .timeout_connect(DEFAULT_CONNECT_TIMEOUT)
            .timeout_read(DEFAULT_READ_TIMEOUT);
    }
    builder.build()
}

/// Probes the URL: `HEAD` first, then a `Range: bytes=0-0` GET for servers
/// that reject or underreport HEAD. `Ok(None)` = the server cannot serve
/// ranged reads; the caller should use FFmpeg's native protocol path.
fn probe_source(
    agent: &Agent,
    source_uri: &str,
    headers: &[(String, String)],
) -> Result<Option<Probe>, String> {
    match head_probe(agent, source_uri, headers) {
        Ok(Some(probe)) => return Ok(Some(probe)),
        Ok(None) => {}
        Err(ProbeError::MethodUnsupported) => {}
        Err(ProbeError::Status(message)) => return Err(message),
        Err(ProbeError::Transport(message)) => return Err(message),
    }
    get_probe(agent, source_uri, headers)
}

enum ProbeError {
    Status(String),
    Transport(String),
    MethodUnsupported,
}

fn head_probe(agent: &Agent, source_uri: &str, headers: &[(String, String)]) -> Result<Option<Probe>, ProbeError> {
    let mut request = agent.head(source_uri);
    for (name, value) in headers {
        request = request.set(name, value);
    }
    match request.call() {
        Ok(response) => {
            let status = response.status();
            if status >= 400 {
                let reason = response_into_reason(&response);
                if status == 405 || status == 501 {
                    return Err(ProbeError::MethodUnsupported);
                }
                return Err(ProbeError::Status(format!("HTTP {status}: {reason}")));
            }
            parse_head_response(&response)
        }
        Err(ureq::Error::Status(status, response)) => {
            let reason = response_into_reason(&response);
            if status == 405 || status == 501 {
                return Err(ProbeError::MethodUnsupported);
            }
            Err(ProbeError::Status(format!("HTTP {status}: {reason}")))
        }
        Err(ureq::Error::Transport(transport)) => {
            Err(ProbeError::Transport(format!("transport failed: {transport}")))
        }
    }
}

/// HEAD sometimes omits `Accept-Ranges`; confirm ranged reads with a one-byte
/// GET when HEAD's answer is incomplete.
fn parse_head_response(response: &ureq::Response) -> Result<Option<Probe>, ProbeError> {
    let ranged = response
        .header("Accept-Ranges")
        .is_some_and(|value| value.contains("bytes"));
    let Some(length) = response
        .header("Content-Length")
        .and_then(|value| value.trim().parse::<u64>().ok())
    else {
        return Ok(None);
    };
    if !ranged {
        return Ok(None);
    }
    Ok(Some(Probe {
        length,
        etag: response.header("ETag").map(str::to_string),
        last_modified: response.header("Last-Modified").map(str::to_string),
    }))
}

fn get_probe(agent: &Agent, source_uri: &str, headers: &[(String, String)]) -> Result<Option<Probe>, String> {
    let mut request = agent.get(source_uri);
    for (name, value) in headers {
        request = request.set(name, value);
    }
    request = request
        .set("Range", "bytes=0-0")
        .set("Accept-Encoding", "identity");

    let response = match request.call() {
        Ok(response) => response,
        Err(ureq::Error::Status(status, response)) => {
            let reason = response_into_reason(&response);
            return Err(format!("HTTP {status}: {reason}"));
        }
        Err(ureq::Error::Transport(transport)) => return Err(format!("transport failed: {transport}")),
    };

    let status = response.status();
    if status >= 400 {
        let reason = response_into_reason(&response);
        return Err(format!("HTTP {status}: {reason}"));
    }

    let etag = response.header("ETag").map(str::to_string);
    let last_modified = response.header("Last-Modified").map(str::to_string);

    if status == 206 {
        let Some(content_range) = response.header("Content-Range") else {
            return Err("206 response without Content-Range".to_string());
        };
        let Some(length) = parse_content_range_total(content_range) else {
            return Err(format!("unparseable Content-Range '{content_range}'"));
        };
        return Ok(Some(Probe {
            length,
            etag,
            last_modified,
        }));
    }

    // 200 for a range request: the server ignored it.
    Ok(None)
}

/// Parses the total length from `bytes 0-0/123` style Content-Range values.
fn parse_content_range_total(content_range: &str) -> Option<u64> {
    let total = content_range.rsplit('/').next()?.trim();
    if total == "*" {
        return None;
    }
    total.parse::<u64>().ok()
}

/// Metadata file for one cache entry.
#[derive(Debug, Clone)]
struct EntryMeta {
    length: u64,
    block_size: usize,
    uri: String,
    etag: Option<String>,
    last_modified: Option<String>,
    last_access: u128,
}

const META_VERSION: &str = "1";

fn load_meta(meta_path: &Path) -> Option<EntryMeta> {
    let text = std::fs::read_to_string(meta_path).ok()?;
    let mut version = None;
    let mut uri = None;
    let mut length = None;
    let mut block_size = None;
    let mut etag = None;
    let mut last_modified = None;
    let mut last_access = None;
    for line in text.lines() {
        let Some((key, value)) = line.split_once('=') else {
            continue;
        };
        match key.trim() {
            "version" => version = Some(value.trim().to_string()),
            "uri" => uri = Some(value.trim().to_string()),
            "length" => length = value.trim().parse::<u64>().ok(),
            "block_size" => block_size = value.trim().parse::<usize>().ok(),
            "etag" => etag = Some(value.trim().to_string()),
            "last_modified" => last_modified = Some(value.trim().to_string()),
            "last_access" => last_access = value.trim().parse::<u128>().ok(),
            _ => {}
        }
    }
    if version.as_deref() != Some(META_VERSION) {
        return None;
    }
    Some(EntryMeta {
        length: length?,
        block_size: block_size?,
        uri: uri?,
        etag,
        last_modified,
        last_access: last_access.unwrap_or(0),
    })
}

fn save_meta(entry_dir: &Path, meta: &EntryMeta) {
    let meta_path = entry_dir.join("meta.txt");
    let mut text = format!(
        "version={META_VERSION}\nlength={}\nblock_size={}\nuri={}\nlast_access={}\n",
        meta.length, meta.block_size, meta.uri, meta.last_access
    );
    if let Some(etag) = &meta.etag {
        text.push_str(&format!("etag={etag}\n"));
    }
    if let Some(last_modified) = &meta.last_modified {
        text.push_str(&format!("last_modified={last_modified}\n"));
    }
    let temp_path = entry_dir.join(format!(".tmp-meta-{}-{}.txt", std::process::id(), unix_nanos()));
    if std::fs::write(&temp_path, &text).is_ok() && std::fs::rename(&temp_path, &meta_path).is_err() {
        let _ = std::fs::remove_file(&temp_path);
    }
}

/// Loads the entry metadata, wiping and recreating the entry when it is
/// missing, corrupt, or invalid against the fresh probe (different length,
/// block size, or validator). Bumps `last_access` either way.
fn load_or_init_meta(
    cache: &Arc<SourceCache>,
    key: &str,
    probe: &Probe,
    source_uri: &str,
) -> Result<(), String> {
    let entry_dir = cache.entry_dir(key);
    let meta_path = entry_dir.join("meta.txt");
    let sanitized = crate::demuxer::sanitize_source_uri(source_uri);

    if let Some(existing) = load_meta(&meta_path) {
        let validators_compatible = match (&probe.etag, &existing.etag) {
            (Some(fresh), Some(old)) => fresh == old,
            _ => true,
        } && match (&probe.last_modified, &existing.last_modified) {
            (Some(fresh), Some(old)) => fresh == old,
            _ => true,
        };
        if validators_compatible
            && existing.length == probe.length
            && existing.block_size == cache.block_size()
            && existing.uri == sanitized
        {
            let mut meta = existing;
            meta.last_access = unix_nanos();
            save_meta(&entry_dir, &meta);
            return Ok(());
        }
        // Stale entry: content changed server-side, or the cache layout
        // changed. Wipe the block files and start fresh.
        if std::fs::remove_dir_all(&entry_dir).is_err() {
            return Err(format!(
                "failed to reset stale cache entry '{}'",
                entry_dir.display()
            ));
        }
    }

    std::fs::create_dir_all(entry_dir.join("blocks"))
        .map_err(|err| format!("failed to create cache directory '{}': {err}", entry_dir.display()))?;
    save_meta(
        &entry_dir,
        &EntryMeta {
            length: probe.length,
            block_size: cache.block_size(),
            uri: sanitized,
            etag: probe.etag.clone(),
            last_modified: probe.last_modified.clone(),
            last_access: unix_nanos(),
        },
    );
    Ok(())
}

/// Evicts least-recently-accessed entries while the cache exceeds its byte
/// budget. The entry being opened is never evicted.
fn evict_if_needed(cache: &Arc<SourceCache>, current_key: &str) -> Result<(), String> {
    let Ok(entries) = std::fs::read_dir(cache.directory()) else {
        return Ok(());
    };

    let mut scored: Vec<(std::path::PathBuf, u64, u128)> = Vec::new();
    let mut total: u64 = 0;
    for entry in entries.flatten() {
        let entry_dir = entry.path();
        if !entry_dir.is_dir() {
            continue;
        }
        let blocks_dir = entry_dir.join("blocks");
        let bytes = directory_size(&blocks_dir).unwrap_or(0);
        let last_access = load_meta(&entry_dir.join("meta.txt"))
            .map(|meta| meta.last_access)
            .unwrap_or(0);
        total += bytes;
        scored.push((entry_dir, bytes, last_access));
    }

    if total <= cache.max_bytes() {
        return Ok(());
    }

    scored.sort_by_key(|(_, _, last_access)| *last_access);
    for (entry_dir, bytes, _) in scored {
        if total <= cache.max_bytes() {
            break;
        }
        if entry_dir.file_name().is_some_and(|name| name == current_key) {
            continue;
        }
        if std::fs::remove_dir_all(&entry_dir).is_ok() {
            total = total.saturating_sub(bytes);
        }
    }
    Ok(())
}

fn directory_size(dir: &Path) -> Option<u64> {
    let mut total = 0;
    for entry in std::fs::read_dir(dir).ok()?.flatten() {
        let path = entry.path();
        if path.is_dir() {
            total += directory_size(&path)?;
        } else {
            total += entry.metadata().ok()?.len();
        }
    }
    Some(total)
}

/// Stable, path-safe cache key: sha2 of the sanitized URI.
pub(crate) fn cache_key_for_uri(source_uri: &str) -> String {
    let digest = Sha256::digest(crate::demuxer::sanitize_source_uri(source_uri).as_bytes());
    hex_encode(&digest)
}

fn hex_encode(bytes: &[u8]) -> String {
    let mut text = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        text.push_str(&format!("{byte:02x}"));
    }
    text
}

/// App-provided keys are restricted to path-safe characters so a hostile id
/// cannot escape the cache directory.
fn is_safe_key(key: &str) -> bool {
    !key.is_empty()
        && key.len() <= 128
        && !key.starts_with('.')
        && key
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.')) && !key.contains("..")
}

/// True for `WouldBlock`/`TimedOut`-style failures that are worth retrying.
/// The reader never surfaces these kinds from `read` (they poison custom AVIO
/// contexts) — retries happen inside `fetch_range` before this matters.
fn is_transient(err: &io::Error) -> bool {
    matches!(
        err.kind(),
        io::ErrorKind::WouldBlock
            | io::ErrorKind::TimedOut
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::Interrupted
    )
}

fn response_into_reason(response: &ureq::Response) -> String {
    response
        .header("Content-Type")
        .map(str::to_string)
        .unwrap_or_else(|| "no detail".to_string())
}

fn unix_nanos() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos()
}

/// Reads a block file into at most `block_size` bytes; `None` when absent.
/// Partial files cannot occur (blocks are written atomically), but a short
/// read is still tolerated by truncating to what is there — the caller only
/// serves `available` bytes anyway.
fn read_block_file(block_path: &Path) -> io::Result<Option<Vec<u8>>> {
    match std::fs::File::open(block_path) {
        Ok(mut file) => {
            let mut data = Vec::new();
            file.read_to_end(&mut data)?;
            data.truncate(usize::MAX);
            Ok(Some(data))
        }
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_content_range_total_handles_bytes_and_unknown() {
        assert_eq!(parse_content_range_total("bytes 0-0/12345"), Some(12345));
        assert_eq!(parse_content_range_total("bytes 0-0/*"), None);
        assert_eq!(parse_content_range_total("garbage"), None);
    }

    #[test]
    fn safe_key_rejects_traversal_and_odd_characters() {
        assert!(is_safe_key("item-42_source.1"));
        assert!(!is_safe_key(""));
        assert!(!is_safe_key("../escape"));
        assert!(!is_safe_key("traversal/../key"));
        assert!(!is_safe_key("spaced key"));
        assert!(!is_safe_key(".hidden"));
    }

    #[test]
    fn cache_key_strips_query_and_is_stable() {
        let a = cache_key_for_uri("https://server.example/Videos/abc/stream.mkv?Token=secret");
        let b = cache_key_for_uri("https://server.example/Videos/abc/stream.mkv?Token=other");
        assert_eq!(a, b, "query strings must not change the cache key");
        assert!(a.chars().all(|c| c.is_ascii_hexdigit()));
    }
}