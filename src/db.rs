//! SQLite storage for IP history, stream leases and per-model usage.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use rusqlite::{params, Connection, OptionalExtension};
use serde::Serialize;

fn now_epoch() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs_f64())
        .unwrap_or(0.0)
}

#[derive(Debug, Clone, Serialize)]
pub struct IpHistoryEntry {
    pub timestamp: String,
    pub ip: String,
    pub country: Option<String>,
    pub city: Option<String>,
    pub flag: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ModelUsage {
    pub requests: i64,
    pub prompt_tokens: i64,
    pub completion_tokens: i64,
    pub total_tokens: i64,
    pub estimated_cost_usd: f64,
}

struct DbInner {
    path: PathBuf,
    lock: Mutex<()>,
}

/// Cheaply cloneable handle to the metrics database.
#[derive(Clone)]
pub struct Db {
    inner: Arc<DbInner>,
}

impl Db {
    pub fn new(path: PathBuf) -> Self {
        Self {
            inner: Arc::new(DbInner {
                path,
                lock: Mutex::new(()),
            }),
        }
    }

    pub fn path(&self) -> &std::path::Path {
        &self.inner.path
    }

    fn open_conn(&self) -> rusqlite::Result<Connection> {
        if let Some(parent) = self.inner.path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }
        let conn = Connection::open(&self.inner.path)?;
        conn.busy_timeout(Duration::from_secs(5))?;
        let _ = conn.pragma_update(None, "journal_mode", "WAL");
        let _ = conn.pragma_update(None, "synchronous", "NORMAL");
        Ok(conn)
    }

    /// Run a closure with a fresh connection and the in-process DB lock,
    /// retrying briefly when SQLite reports the database is busy.
    fn with_conn<T>(&self, f: impl Fn(&Connection) -> rusqlite::Result<T>) -> rusqlite::Result<T> {
        let mut last_error = None;
        for attempt in 0..3 {
            let _guard = self.inner.lock.lock().unwrap_or_else(|e| e.into_inner());
            let result = (|| {
                let conn = self.open_conn()?;
                f(&conn)
            })();
            match result {
                Ok(value) => return Ok(value),
                Err(error) => {
                    let busy = error.to_string().to_ascii_lowercase().contains("busy");
                    if busy && attempt < 2 {
                        last_error = Some(error);
                        drop(_guard);
                        std::thread::sleep(Duration::from_millis(100 * (attempt + 1) as u64));
                        continue;
                    }
                    return Err(error);
                }
            }
        }
        Err(last_error.unwrap_or_else(|| rusqlite::Error::InvalidQuery))
    }

    /// Create tables and migrate older schemas.
    pub fn init(&self) -> anyhow::Result<()> {
        self.with_conn(|conn| {
            conn.execute_batch(
                r#"
                CREATE TABLE IF NOT EXISTS ip_history (
                    id INTEGER PRIMARY KEY AUTOINCREMENT,
                    timestamp DATETIME DEFAULT CURRENT_TIMESTAMP,
                    ip TEXT NOT NULL,
                    country TEXT,
                    city TEXT,
                    flag TEXT
                );
                CREATE TABLE IF NOT EXISTS active_flow_leases (
                    id TEXT PRIMARY KEY,
                    expires_at REAL NOT NULL
                );
                CREATE TABLE IF NOT EXISTS model_usage (
                    model_name TEXT PRIMARY KEY,
                    requests INTEGER DEFAULT 0,
                    prompt_tokens INTEGER DEFAULT 0,
                    completion_tokens INTEGER DEFAULT 0,
                    total_tokens INTEGER DEFAULT 0,
                    estimated_cost_usd REAL DEFAULT 0.0
                );
                "#,
            )?;
            // Migrate legacy databases that predate the city column.
            let columns: Vec<String> = {
                let mut stmt = conn.prepare("PRAGMA table_info(ip_history)")?;
                let rows = stmt.query_map([], |row| row.get::<_, String>(1))?;
                rows.filter_map(Result::ok).collect()
            };
            if !columns.iter().any(|column| column == "city") {
                conn.execute("ALTER TABLE ip_history ADD COLUMN city TEXT", [])?;
                tracing::info!("Migrated ip_history: added city column");
            }
            Ok(())
        })?;
        tracing::info!("Database initialized at {}", self.inner.path.display());
        Ok(())
    }

    /// Register (or refresh) an in-flight streaming flow lease.
    pub async fn acquire_flow_lease(&self, lease_id: &str, ttl_seconds: f64) -> bool {
        let this = self.clone();
        let lease_id = lease_id.to_string();
        let expires_at = now_epoch() + ttl_seconds;
        tokio::task::spawn_blocking(move || {
            this.with_conn(|conn| {
                conn.execute(
                    "INSERT OR REPLACE INTO active_flow_leases (id, expires_at) VALUES (?, ?)",
                    params![lease_id, expires_at],
                )?;
                Ok(())
            })
        })
        .await
        .ok()
        .and_then(Result::ok)
        .is_some()
    }

    /// Remove a flow lease when its stream finishes.
    pub async fn release_flow_lease(&self, lease_id: &str) -> bool {
        let this = self.clone();
        let lease_id = lease_id.to_string();
        tokio::task::spawn_blocking(move || {
            this.with_conn(|conn| {
                conn.execute(
                    "DELETE FROM active_flow_leases WHERE id = ?",
                    params![lease_id],
                )?;
                Ok(())
            })
        })
        .await
        .ok()
        .and_then(Result::ok)
        .is_some()
    }

    /// True when any unexpired stream lease exists.
    ///
    /// A missing leases table means no lease was ever acquired (older DBs),
    /// not that a flow is active.
    pub async fn has_active_flow_leases(&self) -> bool {
        if !self.inner.path.exists() {
            return false;
        }
        let this = self.clone();
        tokio::task::spawn_blocking(move || {
            let now = now_epoch();
            let result = this.with_conn(|conn| {
                conn.execute(
                    "DELETE FROM active_flow_leases WHERE expires_at <= ?",
                    params![now],
                )?;
                let row: Option<i64> = conn
                    .query_row("SELECT 1 FROM active_flow_leases LIMIT 1", [], |r| r.get(0))
                    .optional()?;
                Ok(row.is_some())
            });
            match result {
                Ok(active) => active,
                Err(error) => {
                    if error
                        .to_string()
                        .to_ascii_lowercase()
                        .contains("no such table")
                    {
                        false
                    } else {
                        tracing::warn!("Unable to inspect active stream leases: {error}");
                        true
                    }
                }
            }
        })
        .await
        .unwrap_or(false)
    }

    pub async fn record_ip(&self, ip: &str, country: &str, city: &str, flag: &str) {
        let this = self.clone();
        let (ip, country, city, flag) = (
            ip.to_string(),
            country.to_string(),
            city.to_string(),
            flag.to_string(),
        );
        let result = tokio::task::spawn_blocking(move || {
            this.with_conn(|conn| {
                conn.execute(
                    "INSERT INTO ip_history (ip, country, city, flag) VALUES (?, ?, ?, ?)",
                    params![ip, country, city, flag],
                )?;
                Ok(())
            })
        })
        .await;
        if let Ok(Err(error)) = result {
            tracing::warn!("Failed to record IP history: {error}");
        }
    }

    pub async fn get_recent_ips(&self, limit: i64) -> Vec<IpHistoryEntry> {
        let this = self.clone();
        let result = tokio::task::spawn_blocking(move || {
            this.with_conn(|conn| {
                let mut stmt = conn.prepare(
                    "SELECT timestamp, ip, country, city, flag FROM ip_history ORDER BY id DESC LIMIT ?",
                )?;
                let rows = stmt.query_map(params![limit], |row| {
                    Ok(IpHistoryEntry {
                        timestamp: row.get(0)?,
                        ip: row.get(1)?,
                        country: row.get(2)?,
                        city: row.get(3)?,
                        flag: row.get(4)?,
                    })
                })?;
                rows.collect::<rusqlite::Result<Vec<_>>>()
            })
        })
        .await;
        match result {
            Ok(Ok(entries)) => entries,
            Ok(Err(error)) => {
                tracing::warn!("Failed to query IP history: {error}");
                Vec::new()
            }
            Err(error) => {
                tracing::warn!("Failed to query IP history: {error}");
                Vec::new()
            }
        }
    }

    pub async fn record_usage(
        &self,
        model_name: &str,
        prompt_tokens: i64,
        completion_tokens: i64,
        cost: f64,
    ) {
        let this = self.clone();
        let model_name = model_name.to_string();
        let total = prompt_tokens + completion_tokens;
        let result = tokio::task::spawn_blocking(move || {
            this.with_conn(|conn| {
                conn.execute(
                    r#"
                    INSERT INTO model_usage (model_name, requests, prompt_tokens, completion_tokens, total_tokens, estimated_cost_usd)
                    VALUES (?, 1, ?, ?, ?, ?)
                    ON CONFLICT(model_name) DO UPDATE SET
                        requests = requests + 1,
                        prompt_tokens = prompt_tokens + excluded.prompt_tokens,
                        completion_tokens = completion_tokens + excluded.completion_tokens,
                        total_tokens = total_tokens + excluded.total_tokens,
                        estimated_cost_usd = estimated_cost_usd + excluded.estimated_cost_usd
                    "#,
                    params![model_name, prompt_tokens, completion_tokens, total, cost],
                )?;
                Ok(())
            })
        })
        .await;
        if let Ok(Err(error)) = result {
            tracing::warn!("Failed to record model usage: {error}");
        }
    }

    pub async fn load_all_usage(&self) -> BTreeMap<String, ModelUsage> {
        let this = self.clone();
        let result = tokio::task::spawn_blocking(move || {
            this.with_conn(|conn| {
                let mut stmt = conn.prepare(
                    "SELECT model_name, requests, prompt_tokens, completion_tokens, total_tokens, estimated_cost_usd FROM model_usage",
                )?;
                let rows = stmt.query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        ModelUsage {
                            requests: row.get(1)?,
                            prompt_tokens: row.get(2)?,
                            completion_tokens: row.get(3)?,
                            total_tokens: row.get(4)?,
                            estimated_cost_usd: row.get(5)?,
                        },
                    ))
                })?;
                rows.collect::<rusqlite::Result<BTreeMap<_, _>>>()
            })
        })
        .await;
        match result {
            Ok(Ok(usage)) => usage,
            Ok(Err(error)) => {
                tracing::warn!("Failed to load model usage: {error}");
                BTreeMap::new()
            }
            Err(error) => {
                tracing::warn!("Failed to load model usage: {error}");
                BTreeMap::new()
            }
        }
    }
}
