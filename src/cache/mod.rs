//! Opt-in on-disk block cache for remote sources.
//!
//! [`SourceCache`] is the always-compiled handle: a configuration (directory,
//! byte budget, block size) shared via `Arc` on [`crate::demuxer::MediaSource`].
//! The HTTP range reader that feeds it lives in [`http`] and is only built
//! when the `http-cache` feature is enabled (which implies `ffmpeg`).
//!
//! Cache layout per source (key = sha2 of the sanitized URI, or an app-provided
//! stable id such as a Jellyfin item/source id):
//!
//! ```text
//! <directory>/<key>/meta.txt        length, block size, validators, last access
//! <directory>/<key>/blocks/0.bin    first block_size bytes
//! <directory>/<key>/blocks/1.bin    next block_size bytes
//! ...
//! ```
//!
//! Blocks are written atomically (temp file + rename) and never contain
//! credentials; the stored URI is sanitized (query strings stripped) so tokens
//! never reach disk.

use std::{
    path::{Path, PathBuf},
    sync::Arc,
};

use crate::error::{EngineError, Result};

#[cfg(feature = "http-cache")]
pub(crate) mod http;

/// Configuration for a [`SourceCache`].
#[derive(Debug, Clone)]
pub struct SourceCacheConfig {
    /// Root directory for all cached entries. Created on [`SourceCache::new`].
    pub directory: PathBuf,
    /// Total byte budget across all entries; oldest-accessed entries are
    /// evicted when a new reader pushes past it.
    pub max_bytes: u64,
    /// Block size for disk files and HTTP range fetches. Must be non-zero.
    pub block_size: usize,
    /// How many blocks to prefetch (synchronously) past the block being read.
    /// 0 disables prefetching.
    pub read_ahead_blocks: usize,
}

impl SourceCacheConfig {
    /// Sensible defaults: a per-user cache directory, 4 GiB budget,
    /// 4 MiB blocks, one prefetched block.
    pub fn default_directory() -> PathBuf {
        if let Some(cache_dir) = std::env::var_os("LOCALAPPDATA") {
            return PathBuf::from(cache_dir)
                .join("media-playback-engine")
                .join("source-cache");
        }
        std::env::temp_dir()
            .join("media-playback-engine")
            .join("source-cache")
    }
}

impl Default for SourceCacheConfig {
    fn default() -> Self {
        Self {
            directory: SourceCacheConfig::default_directory(),
            max_bytes: 4 * 1024 * 1024 * 1024,
            block_size: 4 * 1024 * 1024,
            read_ahead_blocks: 1,
        }
    }
}

/// Shared handle for the on-disk source cache. Clone the `Arc` into every
/// [`crate::demuxer::MediaSource`] that should read from it.
pub struct SourceCache {
    directory: PathBuf,
    max_bytes: u64,
    block_size: usize,
    read_ahead_blocks: usize,
}

impl std::fmt::Debug for SourceCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SourceCache")
            .field("directory", &self.directory)
            .field("max_bytes", &self.max_bytes)
            .field("block_size", &self.block_size)
            .field("read_ahead_blocks", &self.read_ahead_blocks)
            .finish()
    }
}

impl SourceCache {
    /// Creates the cache handle and its root directory.
    pub fn new(config: SourceCacheConfig) -> Result<Arc<Self>> {
        if config.block_size == 0 {
            return Err(EngineError::Backend {
                component: "source cache",
                message: "block_size must be non-zero".to_string(),
            });
        }
        std::fs::create_dir_all(&config.directory).map_err(|err| EngineError::Backend {
            component: "source cache",
            message: format!(
                "failed to create cache directory '{}': {err}",
                config.directory.display()
            ),
        })?;
        Ok(Arc::new(Self {
            directory: config.directory,
            max_bytes: config.max_bytes,
            block_size: config.block_size,
            read_ahead_blocks: config.read_ahead_blocks,
        }))
    }

    pub fn directory(&self) -> &Path {
        &self.directory
    }

    pub fn max_bytes(&self) -> u64 {
        self.max_bytes
    }

    pub fn block_size(&self) -> usize {
        self.block_size
    }

    pub fn read_ahead_blocks(&self) -> usize {
        self.read_ahead_blocks
    }

    /// Entry directory for `key` (created on demand by the reader).
    #[cfg(feature = "http-cache")]
    pub(crate) fn entry_dir(&self, key: &str) -> PathBuf {
        self.directory.join(key)
    }

    #[cfg(feature = "http-cache")]
    pub(crate) fn blocks_dir(&self, key: &str) -> PathBuf {
        self.entry_dir(key).join("blocks")
    }
}