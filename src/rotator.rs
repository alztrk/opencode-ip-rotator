//! Cloudflare WARP IP rotation controller.

use std::net::TcpStream;
use std::path::Path;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use serde::Serialize;
use serde_json::{json, Value};
use tokio::sync::watch;

use crate::client::ClientFactory;
use crate::config::Config;
use crate::db::Db;
use crate::proxy_pool::ProxyPool;

#[derive(Debug, Clone, Serialize)]
pub struct IpLocation {
    pub country: String,
    #[serde(rename = "countryCode")]
    pub country_code: String,
    pub city: String,
    pub flag: String,
}

impl Default for IpLocation {
    fn default() -> Self {
        Self {
            country: "Unknown".to_string(),
            country_code: "UN".to_string(),
            city: String::new(),
            flag: "🌐".to_string(),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct RotatorHistoryEntry {
    pub ip: String,
    pub country: String,
    pub flag: String,
    pub timestamp: String,
    pub reason: String,
}

pub struct Rotator {
    pub config: Config,
    pub db: Db,
    pub clients: ClientFactory,
    pub proxy_pool: Arc<ProxyPool>,
    current_ip: RwLock<Option<String>>,
    rotation_count: AtomicU64,
    ip_history: Mutex<Vec<RotatorHistoryEntry>>,
    rotation_lock: tokio::sync::Mutex<()>,
    http_server_started: AtomicBool,
    last_rotation_trigger_at: Mutex<Option<Instant>>,
    pub active_flows: AtomicUsize,
}

impl Rotator {
    pub fn new(config: Config, db: Db, clients: ClientFactory, proxy_pool: Arc<ProxyPool>) -> Self {
        Self {
            config,
            db,
            clients,
            proxy_pool,
            current_ip: RwLock::new(None),
            rotation_count: AtomicU64::new(0),
            ip_history: Mutex::new(Vec::new()),
            rotation_lock: tokio::sync::Mutex::new(()),
            http_server_started: AtomicBool::new(false),
            last_rotation_trigger_at: Mutex::new(None),
            active_flows: AtomicUsize::new(0),
        }
    }

    pub fn current_ip(&self) -> Option<String> {
        self.current_ip
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn set_current_ip(&self, ip: Option<String>) {
        *self.current_ip.write().unwrap_or_else(|e| e.into_inner()) = ip;
    }

    pub fn rotation_count(&self) -> u64 {
        self.rotation_count.load(Ordering::Relaxed)
    }

    pub fn history(&self) -> Vec<RotatorHistoryEntry> {
        self.ip_history
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn set_http_server_started(&self, started: bool) {
        self.http_server_started.store(started, Ordering::Relaxed);
    }

    pub fn http_server_started(&self) -> bool {
        self.http_server_started.load(Ordering::Relaxed)
    }

    pub fn flow_started(&self) {
        self.active_flows.fetch_add(1, Ordering::Relaxed);
    }

    pub fn flow_finished(&self) {
        self.active_flows.fetch_sub(1, Ordering::Relaxed);
    }

    fn has_local_active_flows(&self) -> bool {
        self.active_flows.load(Ordering::Relaxed) > 0
    }

    // -----------------------------------------------------------------------
    // Public IP & location lookups
    // -----------------------------------------------------------------------
    async fn lookup_public_ip(&self, proxy: Option<&str>, timeout: Duration) -> Option<String> {
        let client = self.clients.build(proxy).ok()?;
        let endpoints: &[(&str, bool)] = &[
            ("https://api.ipify.org?format=json", true),
            ("https://ifconfig.me/ip", false),
        ];
        for (url, is_json) in endpoints {
            let result = client
                .get(*url)
                .header("User-Agent", "Mozilla/5.0")
                .timeout(timeout)
                .send()
                .await;
            let Ok(response) = result else { continue };
            if !response.status().is_success() {
                continue;
            }
            let Ok(text) = response.text().await else {
                continue;
            };
            if *is_json {
                if let Ok(value) = serde_json::from_str::<Value>(&text) {
                    if let Some(ip) = value.get("ip").and_then(Value::as_str) {
                        if !ip.is_empty() {
                            return Some(ip.to_string());
                        }
                    }
                }
            } else if !text.trim().is_empty() {
                return Some(text.trim().to_string());
            }
        }
        None
    }

    /// Fetch the current public IP via the default route.
    pub async fn get_public_ip(&self) -> Option<String> {
        if let Some(ip) = self.lookup_public_ip(None, Duration::from_secs(5)).await {
            return Some(ip);
        }
        // urllib-style fallback endpoints.
        let client = self.clients.build(None).ok()?;
        for url in [
            "https://api.ipify.org?format=json",
            "https://api4.my-ip.io/v2/ip.json",
            "https://httpbin.org/ip",
        ] {
            let Ok(response) = client
                .get(url)
                .header("User-Agent", "Mozilla/5.0")
                .timeout(Duration::from_secs(5))
                .send()
                .await
            else {
                continue;
            };
            if !response.status().is_success() {
                continue;
            }
            let Ok(value) = response.json::<Value>().await else {
                continue;
            };
            let ip = value
                .get("ip")
                .and_then(Value::as_str)
                .or_else(|| value.get("origin").and_then(Value::as_str))
                .map(|ip| ip.split(',').next().unwrap_or("").trim().to_string());
            if let Some(ip) = ip.filter(|ip| !ip.is_empty()) {
                return Some(ip);
            }
        }
        None
    }

    pub async fn get_public_ip_via_proxy(&self, proxy: &str) -> Option<String> {
        self.lookup_public_ip(Some(proxy), Duration::from_secs(10))
            .await
    }

    pub async fn get_ip_location(&self, ip: &str) -> IpLocation {
        if ip.is_empty() {
            return IpLocation::default();
        }
        let Ok(client) = self.clients.build(None) else {
            return IpLocation::default();
        };
        let encoded: String = ip
            .bytes()
            .map(|byte| {
                if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~' | b':')
                {
                    (byte as char).to_string()
                } else {
                    format!("%{byte:02X}")
                }
            })
            .collect();
        let url = format!("http://ip-api.com/json/{encoded}");
        let result = client
            .get(&url)
            .header("User-Agent", "Mozilla/5.0")
            .timeout(Duration::from_secs(5))
            .send()
            .await;
        let Ok(response) = result else {
            return IpLocation::default();
        };
        if !response.status().is_success() {
            return IpLocation::default();
        }
        let Ok(data) = response.json::<Value>().await else {
            return IpLocation::default();
        };
        let country_code = data
            .get("countryCode")
            .and_then(Value::as_str)
            .unwrap_or("UN")
            .to_string();
        let flag = flag_for_country_code(&country_code);
        IpLocation {
            country: data
                .get("country")
                .and_then(Value::as_str)
                .unwrap_or("Unknown")
                .to_string(),
            country_code,
            city: data
                .get("city")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_string(),
            flag,
        }
    }

    // -----------------------------------------------------------------------
    // Rotation
    // -----------------------------------------------------------------------
    async fn record_new_ip(&self, new_ip: &str, reason: &str) -> IpLocation {
        self.set_current_ip(Some(new_ip.to_string()));
        self.rotation_count.fetch_add(1, Ordering::Relaxed);
        let location = self.get_ip_location(new_ip).await;
        let timestamp = chrono::Local::now().format("%H:%M:%S").to_string();
        {
            let mut history = self.ip_history.lock().unwrap_or_else(|e| e.into_inner());
            history.push(RotatorHistoryEntry {
                ip: new_ip.to_string(),
                country: location.country.clone(),
                flag: location.flag.clone(),
                timestamp,
                reason: reason.to_string(),
            });
            if history.len() > 20 {
                history.remove(0);
            }
        }
        self.db
            .record_ip(new_ip, &location.country, &location.city, &location.flag)
            .await;
        location
    }

    /// Rotate the egress IP using WARP CLI, a remote rotator service, or the
    /// configured proxy pool (in that order).
    pub async fn rotate_warp(&self, reason: &str) -> bool {
        let Ok(_guard) = self.rotation_lock.try_lock() else {
            tracing::info!(
                "IP rotation already in progress; skipping duplicate request ({reason})."
            );
            return false;
        };

        if self.has_local_active_flows() || self.db.has_active_flow_leases().await {
            tracing::info!("IP rotation skipped — an active streaming flow lease is in progress.");
            return false;
        }

        let old_ip = match self.current_ip() {
            Some(ip) => Some(ip),
            None => self.get_public_ip().await,
        };
        tracing::info!(
            "Initiating guaranteed IP rotation... (Reason: {reason} | Current IP: {})",
            old_ip.as_deref().unwrap_or("unknown")
        );

        let warp_bin = get_warp_bin();
        if which::which(&warp_bin).is_ok() || Path::new(&warp_bin).exists() {
            let max_attempts = 4;
            for attempt in 1..=max_attempts {
                tracing::info!("WARP rotation attempt {attempt}/{max_attempts}...");
                match self.run_warp_rotation_attempt(old_ip.as_deref()).await {
                    Ok(Some(new_ip)) => {
                        let location = self.record_new_ip(&new_ip, reason).await;
                        let total = self.rotation_count();
                        tracing::info!(
                            "Guaranteed WARP IP rotation successful! New Verified IP: {new_ip} {} ({}) (Total Rotations: {total})",
                            location.flag,
                            location.country
                        );
                        if total >= self.config.auto_recycle_threshold {
                            tracing::warn!(
                                "Auto-recycle threshold reached ({total}/{}). Triggering container refresh...",
                                self.config.auto_recycle_threshold
                            );
                            self.trigger_container_recycle();
                        }
                        return true;
                    }
                    Ok(None) => continue,
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                        tracing::error!(
                            "Cloudflare WARP CLI ('{warp_bin}') was not found. Please install Cloudflare WARP and add warp-cli to PATH."
                        );
                        break;
                    }
                    Err(error) => {
                        tracing::error!("Error during WARP rotation attempt {attempt}: {error}");
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                }
            }
        } else {
            tracing::warn!(
                "WARP CLI ('warp-cli') not found locally (checked PATH and \
                 C:\\Program Files\\Cloudflare\\Cloudflare WARP). Native rotation \
                 needs Cloudflare WARP installed (free, no Docker): \
                 https://www.cloudflare.com/products/warp/ — then restart \
                 from an Administrator terminal. Trying remote rotator service..."
            );
        }

        // Remote rotator service fallback. Skip our own HTTP endpoint when
        // this process serves it.
        let mut endpoints = vec!["http://warp-rotator:8001/rotate".to_string()];
        if !self.http_server_started() {
            endpoints.push(format!(
                "http://127.0.0.1:{}/rotate",
                self.config.rotator_port
            ));
        }
        if let Ok(client) = self.clients.build(None) {
            for endpoint in &endpoints {
                let mut request = client
                    .post(endpoint)
                    .header("User-Agent", "rotator-fallback")
                    .body(Vec::<u8>::new())
                    .timeout(Duration::from_secs(35));
                if !self.config.rotator_token.is_empty() {
                    request = request.header("X-Rotator-Token", &self.config.rotator_token);
                }
                let Ok(response) = request.send().await else {
                    continue;
                };
                if response.status().as_u16() != 200 {
                    continue;
                }
                let Ok(data) = response.json::<Value>().await else {
                    continue;
                };
                if data.get("status").and_then(Value::as_str) == Some("success") {
                    if let Some(ip) = data.get("verified_ip").and_then(Value::as_str) {
                        self.set_current_ip(Some(ip.to_string()));
                    }
                    tracing::info!(
                        "Rotation via remote rotator service ({endpoint}) successful. Verified IP: {}",
                        self.current_ip().unwrap_or_else(|| "unknown".to_string())
                    );
                    return true;
                }
            }
        }

        // Proxy rotation as final fallback.
        tracing::warn!("WARP and remote rotator unavailable. Attempting proxy rotation...");
        if let Some(proxy) = self.proxy_pool.next_rotation_proxy() {
            if let Some(new_ip) = self.get_public_ip_via_proxy(&proxy).await {
                if Some(new_ip.as_str()) != old_ip.as_deref() {
                    let proxy_reason = format!("{reason} (via proxy)");
                    let location = self.record_new_ip(&new_ip, &proxy_reason).await;
                    tracing::info!(
                        "Proxy IP rotation successful! New Verified IP: {new_ip} {} ({}) (Total Rotations: {})",
                        location.flag,
                        location.country,
                        self.rotation_count()
                    );
                    return true;
                }
                tracing::warn!("Proxy rotation failed to provide a different IP.");
            } else {
                tracing::warn!("Proxy rotation failed to provide a different IP.");
            }
        } else {
            tracing::warn!("No proxies available for rotation.");
        }

        tracing::error!("All IP rotation methods failed (WARP, remote rotator, proxy).");
        tracing::error!(
            "No rotation path is available on this machine: install \
             Cloudflare WARP (native, no Docker) and run as Administrator, \
             add proxies to proxies.txt, or run the warp-rotator container \
             via Docker. Current IP {} stays unchanged until then.",
            old_ip.as_deref().unwrap_or("unknown")
        );
        false
    }

    /// Run one WARP re-registration attempt. `Ok(Some(ip))` means a fresh,
    /// verified IP was obtained.
    async fn run_warp_rotation_attempt(
        &self,
        old_ip: Option<&str>,
    ) -> std::io::Result<Option<String>> {
        let warp_bin = get_warp_bin();
        run_warp_cmd(&warp_bin, &["disconnect"], 10).await?;
        tokio::time::sleep(Duration::from_secs(1)).await;

        run_warp_cmd(&warp_bin, &["registration", "delete"], 10).await?;
        for _ in 0..10 {
            tokio::time::sleep(Duration::from_millis(300)).await;
            let check = run_warp_cmd(&warp_bin, &["registration", "show"], 10).await?;
            let stdout = String::from_utf8_lossy(&check.stdout);
            let stderr = String::from_utf8_lossy(&check.stderr);
            if stdout.contains("Missing registration") || stderr.contains("Missing registration") {
                break;
            }
        }
        run_warp_cmd(&warp_bin, &["registration", "new"], 10).await?;
        tokio::time::sleep(Duration::from_millis(500)).await;
        if !self.config.is_docker {
            run_warp_cmd(&warp_bin, &["mode", "proxy"], 10).await?;
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
        let connect = run_warp_cmd(&warp_bin, &["connect"], 10).await?;
        if !connect.status.success() {
            tracing::warn!("WARP connect returned a non-zero exit status; retrying.");
            return Ok(None);
        }
        tokio::time::sleep(Duration::from_secs(3)).await;
        let new_ip = self.get_public_ip().await;
        match new_ip {
            Some(new_ip) if Some(new_ip.as_str()) != old_ip => Ok(Some(new_ip)),
            Some(new_ip) => {
                tracing::warn!(
                    "Assigned IP ({new_ip}) was identical to old IP ({}). Retrying fresh registration...",
                    old_ip.unwrap_or("unknown")
                );
                Ok(None)
            }
            None => {
                tracing::warn!("Could not verify a public IP after WARP connect; retrying...");
                Ok(None)
            }
        }
    }

    fn trigger_container_recycle(&self) {
        self.rotation_count.store(0, Ordering::Relaxed);
        tracing::warn!(
            "AUTO_RECYCLE_THRESHOLD reached; no recycle mechanism is configured. \
             Restart the rotator container manually if a fresh WARP registration is needed."
        );
    }

    /// Ask the rotator service to rotate after an upstream 429 (with cooldown).
    pub async fn trigger_ip_rotation(&self) -> bool {
        if !self.config.rotate_on_429 {
            return false;
        }
        let cooldown = self.config.rotate_on_429_cooldown;
        {
            let mut last = self
                .last_rotation_trigger_at
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if let Some(at) = *last {
                if cooldown > 0 && at.elapsed() < Duration::from_secs(cooldown) {
                    tracing::info!("Skipping IP rotation trigger (cooldown {cooldown}s).");
                    return false;
                }
            }
            *last = Some(Instant::now());
        }

        let mut endpoints: Vec<String> = Vec::new();
        for base in [
            self.config.warp_rotator_url.as_str(),
            "http://127.0.0.1:8001",
        ] {
            let url = format!("{}/rotate", base.trim_end_matches('/'));
            if !endpoints.contains(&url) {
                endpoints.push(url);
            }
        }

        if let Ok(client) = self.clients.build(None) {
            for url in &endpoints {
                let mut request = client
                    .post(url)
                    .header("User-Agent", "opencode-ip-rotator")
                    .body(Vec::<u8>::new())
                    .timeout(Duration::from_secs(35));
                if !self.config.rotator_token.is_empty() {
                    request = request.header("X-Rotator-Token", &self.config.rotator_token);
                }
                match request.send().await {
                    Ok(response) if response.status().as_u16() == 200 => {
                        if let Ok(data) = response.json::<Value>().await {
                            if data.get("status").and_then(Value::as_str) == Some("success") {
                                let verified_ip = data
                                    .get("verified_ip")
                                    .and_then(Value::as_str)
                                    .unwrap_or("unknown");
                                tracing::info!(
                                    "IP rotation triggered via {url} (verified IP: {verified_ip})"
                                );
                                return true;
                            }
                        }
                    }
                    Ok(_) => {}
                    Err(error) => {
                        tracing::debug!("Rotation trigger to {url} failed: {error}");
                    }
                }
            }
        }

        // Native fallback: rotate in-process when no rotator HTTP service is
        // reachable (skipped in Docker, where the rotator container owns WARP).
        if !self.config.is_docker {
            let reason = "Upstream 429 quota (in-process)";
            if self.rotate_in_process_guarded(reason).await {
                tracing::info!("IP rotation succeeded via in-process rotator fallback.");
                return true;
            }
        }

        // All rotation methods failed: don't let the cooldown suppress retry.
        *self
            .last_rotation_trigger_at
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = None;
        false
    }

    /// In-process fallback used by the 429 trigger. Calls `rotate_warp` but
    /// avoids self-deadlocking if the rotation lock is already held.
    async fn rotate_in_process_guarded(&self, reason: &str) -> bool {
        self.rotate_warp(reason).await
    }

    // -----------------------------------------------------------------------
    // Background loops
    // -----------------------------------------------------------------------
    pub async fn health_check_loop(self: Arc<Self>, mut shutdown: watch::Receiver<bool>) {
        let endpoint = self.config.warp_check_endpoint.clone();
        let interval = self.config.warp_check_interval;
        let initial_delay = self.config.warp_retry_delay;
        let max_retries = self.config.warp_max_retries;
        tracing::info!(
            "Health check monitor started. Endpoint: {endpoint} (Interval: {interval}s)"
        );
        let mut retry_count: u32 = 0;

        loop {
            if let Ok(client) = self.clients.build(None) {
                let result = client
                    .head(&endpoint)
                    .header("User-Agent", "WARP-Guard/1.0")
                    .timeout(Duration::from_secs(10))
                    .send()
                    .await;
                match result {
                    Ok(response) if response.status().as_u16() == 200 => {
                        retry_count = 0;
                    }
                    Ok(response) if response.status().as_u16() == 429 => {
                        retry_count += 1;
                        if retry_count <= max_retries {
                            let delay = initial_delay * 2u64.saturating_pow(retry_count - 1);
                            tracing::warn!(
                                "HTTP 429 Rate Limit detected! Retry attempt {retry_count}/{max_retries} — Backoff delay: {delay}s"
                            );
                            tokio::time::sleep(Duration::from_secs(delay)).await;
                            self.rotate_warp(&format!("HTTP 429 - Attempt {retry_count}"))
                                .await;
                        } else {
                            tracing::error!(
                                "Maximum retry attempts ({max_retries}) reached. Pausing health check for 30s."
                            );
                            tokio::time::sleep(Duration::from_secs(30)).await;
                            retry_count = 0;
                        }
                    }
                    Ok(response) => {
                        tracing::warn!(
                            "Health check endpoint returned HTTP {}; not rotating on non-429.",
                            response.status().as_u16()
                        );
                    }
                    Err(error) => {
                        tracing::debug!("Health check error: {error}");
                    }
                }
            }

            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(interval.max(1))) => {}
                _ = shutdown.changed() => {
                    if *shutdown.borrow() { break; }
                }
            }
        }
    }

    pub async fn periodic_rotation_loop(self: Arc<Self>, mut shutdown: watch::Receiver<bool>) {
        let interval = self.config.warp_rotation_interval;
        if interval == 0 {
            return;
        }
        tracing::info!("Periodic IP rotator started. (Interval: {interval}s)");
        loop {
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_secs(interval)) => {}
                _ = shutdown.changed() => {
                    if *shutdown.borrow() { break; }
                }
            }
            if self.has_local_active_flows() || self.db.has_active_flow_leases().await {
                tracing::info!(
                    "Scheduled IP rotation deferred — an active streaming flow lease is in progress."
                );
                continue;
            }
            self.rotate_warp("Scheduled Interval").await;
        }
    }

    pub async fn cleanup_warp(&self) {
        let warp_bin = get_warp_bin();
        if which::which(&warp_bin).is_err() && !Path::new(&warp_bin).exists() {
            return;
        }
        tracing::info!("Disconnecting WARP and cleaning up...");
        if let Err(error) = run_warp_cmd(&warp_bin, &["disconnect"], 10).await {
            tracing::warn!("Error during WARP cleanup: {error}");
        }
        if let Err(error) = run_warp_cmd(&warp_bin, &["registration", "delete"], 10).await {
            tracing::warn!("Error during WARP cleanup: {error}");
        }
        tracing::info!("WARP cleanup complete.");
    }
}

fn flag_for_country_code(code: &str) -> String {
    if code.chars().count() == 2 && code.is_ascii() {
        code.chars()
            .filter_map(|c| char::from_u32(127397 + c as u32))
            .collect()
    } else {
        "🌐".to_string()
    }
}

/// Locate the WARP CLI binary.
pub fn get_warp_bin() -> String {
    if let Ok(path) = which::which("warp-cli") {
        return path.to_string_lossy().into_owned();
    }
    let candidates = [
        r"C:\Program Files\Cloudflare\Cloudflare WARP\warp-cli.exe",
        r"C:\Program Files (x86)\Cloudflare\Cloudflare WARP\warp-cli.exe",
        "/usr/bin/warp-cli",
        "/usr/local/bin/warp-cli",
        "/bin/warp-cli",
    ];
    for candidate in candidates {
        if Path::new(candidate).exists() {
            return candidate.to_string();
        }
    }
    "warp-cli".to_string()
}

async fn run_warp_cmd(
    bin: &str,
    args: &[&str],
    timeout_secs: u64,
) -> std::io::Result<std::process::Output> {
    let mut command = tokio::process::Command::new(bin);
    command
        .arg("--accept-tos")
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    match tokio::time::timeout(Duration::from_secs(timeout_secs), command.output()).await {
        Ok(result) => result,
        Err(_) => Err(std::io::Error::new(
            std::io::ErrorKind::TimedOut,
            "warp-cli timed out",
        )),
    }
}

/// Quick check that a local port is accepting connections.
pub fn local_port_open(port: u16) -> bool {
    let address = std::net::SocketAddr::from(([127, 0, 0, 1], port));
    TcpStream::connect_timeout(&address, Duration::from_millis(300)).is_ok()
}

// ---------------------------------------------------------------------------
// Windows administrator elevation
// ---------------------------------------------------------------------------
#[cfg(windows)]
pub fn is_admin() -> bool {
    unsafe { windows_sys::Win32::UI::Shell::IsUserAnAdmin() != 0 }
}

#[cfg(not(windows))]
pub fn is_admin() -> bool {
    true
}

#[cfg(windows)]
fn quote_windows_arg(arg: &str) -> String {
    if !arg.is_empty() && !arg.chars().any(|c| c == ' ' || c == '\t' || c == '"') {
        return arg.to_string();
    }
    let mut result = String::from("\"");
    let mut backslashes = 0;
    for ch in arg.chars() {
        match ch {
            '\\' => {
                backslashes += 1;
                result.push('\\');
            }
            '"' => {
                for _ in 0..=backslashes {
                    result.push('\\');
                }
                backslashes = 0;
                result.push('"');
            }
            _ => {
                backslashes = 0;
                result.push(ch);
            }
        }
    }
    for _ in 0..backslashes {
        result.push('\\');
    }
    result.push('"');
    result
}

#[cfg(windows)]
fn wide(value: &str) -> Vec<u16> {
    value.encode_utf16().chain(std::iter::once(0)).collect()
}

/// Re-launch this process with a UAC elevation prompt on Windows when not
/// already running as Administrator. Exits the current process on success.
pub fn elevate() {
    #[cfg(windows)]
    {
        if is_admin() {
            return;
        }
        tracing::info!("Requesting administrative privileges...");
        let exe = match std::env::current_exe() {
            Ok(path) => path,
            Err(error) => {
                tracing::error!("Failed to determine current executable: {error}");
                return;
            }
        };
        let args: Vec<String> = std::env::args().skip(1).collect();
        let params = if args.is_empty() {
            String::new()
        } else {
            args.iter()
                .map(|arg| quote_windows_arg(arg))
                .collect::<Vec<_>>()
                .join(" ")
        };
        let operation = wide("runas");
        let file = wide(&exe.to_string_lossy());
        let parameters = wide(&params);
        let result = unsafe {
            windows_sys::Win32::UI::Shell::ShellExecuteW(
                std::ptr::null_mut(),
                operation.as_ptr(),
                file.as_ptr(),
                parameters.as_ptr(),
                std::ptr::null(),
                windows_sys::Win32::UI::WindowsAndMessaging::SW_SHOWNORMAL,
            )
        };
        if result as isize <= 32 {
            tracing::error!("Failed to elevate process (ShellExecuteW returned {result:p}).");
        }
        std::process::exit(0);
    }
    #[cfg(not(windows))]
    {
        // Already privileged on Unix-like systems (or requires sudo).
        let _ = is_admin();
    }
}

/// Helper for tests/diagnostics to inspect the rotator config as JSON.
pub fn config_snapshot(config: &Config) -> Value {
    json!({
        "rotator_port": config.rotator_port,
        "warp_rotator_url": config.warp_rotator_url,
        "warp_rotation_interval": config.warp_rotation_interval,
    })
}
