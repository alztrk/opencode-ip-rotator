//! Round-robin outbound proxy pool loaded from files and environment.

use std::collections::HashMap;
use std::net::{SocketAddr, TcpStream};
use std::path::PathBuf;
use std::sync::Mutex;
use std::time::{Duration, SystemTime};

#[derive(Default)]
struct PoolState {
    pool: Vec<String>,
    index: usize,
    last_mtimes: HashMap<PathBuf, SystemTime>,
    loaded: bool,
    missing_warned: bool,
}

pub struct ProxyPool {
    file: PathBuf,
    root_file: PathBuf,
    env_list: String,
    custom_proxy: String,
    is_docker: bool,
    state: Mutex<PoolState>,
}

impl ProxyPool {
    pub fn new(
        file: PathBuf,
        root_file: PathBuf,
        env_list: String,
        custom_proxy: String,
        is_docker: bool,
    ) -> Self {
        Self {
            file,
            root_file,
            env_list,
            custom_proxy,
            is_docker,
            state: Mutex::new(PoolState::default()),
        }
    }

    pub fn normalize_proxy(line: &str) -> String {
        let line = line.trim();
        if !line.is_empty() && !line.contains("://") {
            format!("http://{line}")
        } else {
            line.to_string()
        }
    }

    /// Load (or hot-reload) the proxy list when file mtimes change.
    pub fn load(&self, force: bool) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let mut files = vec![self.file.clone()];
        if self.root_file != self.file && self.root_file.exists() {
            files.push(self.root_file.clone());
        }

        let mut changed = force || !state.loaded;
        let mut current_mtimes: HashMap<PathBuf, SystemTime> = HashMap::new();
        for path in &files {
            if path.exists() {
                if let Ok(metadata) = path.metadata() {
                    if let Ok(mtime) = metadata.modified() {
                        current_mtimes.insert(path.clone(), mtime);
                        if state.last_mtimes.get(path) != Some(&mtime) {
                            changed = true;
                        }
                    }
                }
            }
        }
        if !changed {
            return;
        }

        let mut proxies = Vec::new();
        for path in &files {
            if path.exists() {
                match std::fs::read_to_string(path) {
                    Ok(contents) => {
                        for line in contents.lines() {
                            let line = line.trim();
                            if !line.is_empty() && !line.starts_with('#') {
                                proxies.push(Self::normalize_proxy(line));
                            }
                        }
                    }
                    Err(error) => {
                        tracing::error!("Error reading proxy file {}: {error}", path.display());
                    }
                }
            }
        }
        if !self.env_list.is_empty() {
            for entry in self.env_list.split(',') {
                let entry = entry.trim();
                if !entry.is_empty() {
                    proxies.push(Self::normalize_proxy(entry));
                }
            }
        }

        // Deduplicate while preserving first-seen order.
        let mut unique = Vec::with_capacity(proxies.len());
        for proxy in proxies {
            if !unique.contains(&proxy) {
                unique.push(proxy);
            }
        }

        state.last_mtimes = current_mtimes;
        state.loaded = true;
        state.pool = unique;
        state.index = 0;
        if !state.pool.is_empty() {
            tracing::info!("Loaded {} proxies into outbound pool.", state.pool.len());
        }
    }

    fn next_from_pool(&self) -> Option<String> {
        self.load(false);
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.pool.is_empty() {
            return None;
        }
        let url = state.pool[state.index % state.pool.len()].clone();
        state.index = state.index.wrapping_add(1);
        Some(url)
    }

    pub fn size(&self) -> usize {
        self.load(false);
        let state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        state.pool.len()
    }

    /// Next proxy for upstream requests.
    ///
    /// Order: configured pool -> CUSTOM_OUTBOUND_PROXY -> local WARP proxy mode
    /// (127.0.0.1:40000) on native hosts -> None.
    pub fn next_outbound(&self) -> Option<String> {
        if let Some(proxy) = self.next_from_pool() {
            return Some(proxy);
        }
        if !self.custom_proxy.is_empty() {
            return Some(self.custom_proxy.clone());
        }
        if !self.is_docker {
            let address = SocketAddr::from(([127, 0, 0, 1], 40000));
            if TcpStream::connect_timeout(&address, Duration::from_millis(300)).is_ok() {
                return Some("socks5://127.0.0.1:40000".to_string());
            }
        }
        self.warn_missing_once();
        None
    }

    /// Round-robin proxy used by the rotator fallback (ignores custom proxy).
    pub fn next_rotation_proxy(&self) -> Option<String> {
        self.next_from_pool()
    }

    fn warn_missing_once(&self) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        if state.missing_warned {
            return;
        }
        state.missing_warned = true;
        tracing::warn!(
            "No outbound proxy configured; upstream request will egress via the \
             host IP directly. Set proxies.txt / PROXY_LIST / \
             CUSTOM_OUTBOUND_PROXY, or REQUIRE_OUTBOUND_PROXY=1 to fail closed."
        );
    }
}
