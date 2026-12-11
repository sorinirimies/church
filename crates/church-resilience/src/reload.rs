//! Hot reload of the TOML configuration: a [`ConfigHandle`] holds the patterns built from a file and builds them again when the file changes, without a restart and without
//! throwing away the state of what did not change. A breaker that is open stays open through a reload that only touched the bulkheads.
//!
//! A file that does not parse, or has an unknown key, is **not** applied: the patterns in use stay as they were, and the error is kept ([`ConfigHandle::last_error`]).
//! Calls already running go on with the instances they hold; only calls that ask [`current`](ConfigHandle::current) afterwards see the new ones.

use crate::config::{ConfigError, Reload, ResilienceConfig, ResilienceInstances};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::time::SystemTime;

struct State {
    config: ResilienceConfig,
    instances: Arc<ResilienceInstances>,
    /// What the file looked like when it was last read: when it was changed and how long it was.
    stamp: Option<(SystemTime, u64)>,
}

/// A configuration file and the patterns built from it, kept up to date. Share it (`Arc`); read the patterns with [`current`](Self::current) for each use rather than
/// holding them for ever.
pub struct ConfigHandle {
    path: PathBuf,
    state: RwLock<State>,
    last_error: Mutex<Option<String>>,
    reloads: AtomicU64,
    failures: AtomicU64,
}

impl std::fmt::Debug for ConfigHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConfigHandle")
            .field("path", &self.path)
            .field("reloads", &self.reloads())
            .field("failures", &self.failures())
            .finish_non_exhaustive()
    }
}

fn stamp(path: &Path) -> Option<(SystemTime, u64)> {
    let m = std::fs::metadata(path).ok()?;
    Some((m.modified().ok()?, m.len()))
}

impl ConfigHandle {
    /// Read `path` and build what it says.
    ///
    /// # Errors
    ///
    /// The file cannot be read or is not a valid configuration (there is nothing to keep using yet).
    pub fn open(path: impl Into<PathBuf>) -> Result<Self, ConfigError> {
        let path = path.into();
        let config = ResilienceConfig::from_file(&path)?;
        let instances = Arc::new(config.build());
        Ok(Self {
            state: RwLock::new(State {
                stamp: stamp(&path),
                config,
                instances,
            }),
            path,
            last_error: Mutex::new(None),
            reloads: AtomicU64::new(0),
            failures: AtomicU64::new(0),
        })
    }

    /// The patterns now. Cheap: ask for them at each use.
    #[must_use]
    pub fn current(&self) -> Arc<ResilienceInstances> {
        Arc::clone(
            &self
                .state
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .instances,
        )
    }

    /// Read the file again and apply it.
    ///
    /// # Errors
    ///
    /// The file cannot be read or is not valid: the patterns in use are **kept as they are** and the error is also kept in [`last_error`](Self::last_error).
    pub fn reload(&self) -> Result<Reload, ConfigError> {
        let new = match ResilienceConfig::from_file(&self.path) {
            Ok(c) => c,
            Err(e) => {
                self.failures.fetch_add(1, Ordering::Relaxed);
                *self
                    .last_error
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner) = Some(e.to_string());
                return Err(e);
            }
        };
        let mut state = self.state.write().unwrap_or_else(PoisonError::into_inner);
        let (instances, report) = new.build_from(&state.config, &state.instances);
        state.instances = Arc::new(instances);
        state.config = new;
        state.stamp = stamp(&self.path);
        drop(state);
        *self
            .last_error
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = None;
        if report.is_change() {
            self.reloads.fetch_add(1, Ordering::Relaxed);
        }
        Ok(report)
    }

    /// [`reload`](Self::reload) only if the file's time of change or length is not what it was when last read. `Ok(None)` when it has not changed.
    ///
    /// # Errors
    ///
    /// As [`reload`](Self::reload).
    pub fn reload_if_changed(&self) -> Result<Option<Reload>, ConfigError> {
        let now = stamp(&self.path);
        if now
            == self
                .state
                .read()
                .unwrap_or_else(PoisonError::into_inner)
                .stamp
        {
            return Ok(None);
        }
        self.reload().map(Some)
    }

    /// How many reloads changed something.
    #[must_use]
    pub fn reloads(&self) -> u64 {
        self.reloads.load(Ordering::Relaxed)
    }

    /// How many reloads were refused because the file was not valid.
    #[must_use]
    pub fn failures(&self) -> u64 {
        self.failures.load(Ordering::Relaxed)
    }

    /// What was wrong with the file the last time a reload was refused; `None` once a reload has worked since.
    #[must_use]
    pub fn last_error(&self) -> Option<String> {
        self.last_error
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Look at the file every `every` and reload it when it changed (with tokio). Stops when the returned task is aborted or dropped with the runtime.
    #[cfg(feature = "tokio")]
    #[must_use]
    pub fn watch(self: &Arc<Self>, every: std::time::Duration) -> tokio::task::JoinHandle<()> {
        let handle = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(every).await;
                // a bad file is counted and kept in `last_error`; the loop goes on and takes the next good one
                let _ = handle.reload_if_changed();
            }
        })
    }
}
