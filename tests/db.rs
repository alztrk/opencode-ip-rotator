//! Ported from `tests/test_rate_limits.py` (DB portions) and core.db
//! behavior: leases, IP history, usage metrics and legacy migrations.

use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::Connection;
use tempfile::tempdir;

use opencode_ip_rotator::db::Db;

fn now_epoch() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs_f64())
        .unwrap_or(0.0)
}

#[tokio::test]
async fn init_db_creates_lease_table_and_roundtrip() {
    let dir = tempdir().unwrap();
    let db = Db::new(dir.path().join("metrics.db"));
    db.init().unwrap();

    let conn = Connection::open(db.path()).unwrap();
    let table_count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='active_flow_leases'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(table_count, 1);
    drop(conn);

    assert!(db.acquire_flow_lease("lease-1", 120.0).await);
    let conn = Connection::open(db.path()).unwrap();
    let id: String = conn
        .query_row("SELECT id FROM active_flow_leases", [], |row| row.get(0))
        .unwrap();
    assert_eq!(id, "lease-1");
    drop(conn);

    assert!(db.release_flow_lease("lease-1").await);
    let conn = Connection::open(db.path()).unwrap();
    let remaining: i64 = conn
        .query_row("SELECT COUNT(*) FROM active_flow_leases", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(remaining, 0);
}

#[tokio::test]
async fn missing_lease_table_does_not_block_rotation() {
    // Regression (issue #6): DBs created before active_flow_leases existed
    // must not be read as "a flow is active".
    let dir = tempdir().unwrap();
    let path = dir.path().join("metrics.db");
    let db = Db::new(path.clone());
    assert!(!db.has_active_flow_leases().await);

    let conn = Connection::open(&path).unwrap();
    conn.execute("CREATE TABLE ip_history (id INTEGER)", [])
        .unwrap();
    drop(conn);
    assert!(!db.has_active_flow_leases().await);

    let conn = Connection::open(&path).unwrap();
    conn.execute(
        "CREATE TABLE active_flow_leases (id TEXT PRIMARY KEY, expires_at REAL NOT NULL)",
        [],
    )
    .unwrap();
    conn.execute(
        "INSERT INTO active_flow_leases VALUES ('live', ?)",
        [now_epoch() + 60.0],
    )
    .unwrap();
    drop(conn);
    assert!(db.has_active_flow_leases().await);
}

#[tokio::test]
async fn expired_leases_do_not_block_rotation() {
    let dir = tempdir().unwrap();
    let db = Db::new(dir.path().join("metrics.db"));
    db.init().unwrap();

    assert!(db.acquire_flow_lease("expired", -5.0).await);
    assert!(!db.has_active_flow_leases().await);
    assert!(db.acquire_flow_lease("live", 60.0).await);
    assert!(db.has_active_flow_leases().await);
}

#[tokio::test]
async fn missing_database_file_has_no_active_leases() {
    let dir = tempdir().unwrap();
    let db = Db::new(dir.path().join("does-not-exist.db"));
    assert!(!db.has_active_flow_leases().await);
    assert!(!db.path().exists());
}

#[tokio::test]
async fn ip_history_records_newest_first() {
    let dir = tempdir().unwrap();
    let db = Db::new(dir.path().join("metrics.db"));
    db.init().unwrap();

    db.record_ip("1.1.1.1", "US", "Los Angeles", "🇺🇸").await;
    db.record_ip("2.2.2.2", "DE", "Frankfurt", "🇩🇪").await;
    db.record_ip("3.3.3.3", "JP", "", "🇯🇵").await;

    let recent = db.get_recent_ips(10).await;
    let ips: Vec<&str> = recent.iter().map(|entry| entry.ip.as_str()).collect();
    assert_eq!(ips, vec!["3.3.3.3", "2.2.2.2", "1.1.1.1"]);
    assert_eq!(recent[1].country.as_deref(), Some("DE"));
    assert_eq!(recent[1].city.as_deref(), Some("Frankfurt"));
    assert_eq!(recent[1].flag.as_deref(), Some("🇩🇪"));
    assert!(!recent[0].timestamp.is_empty());

    let limited = db.get_recent_ips(2).await;
    let limited_ips: Vec<&str> = limited.iter().map(|entry| entry.ip.as_str()).collect();
    assert_eq!(limited_ips, vec!["3.3.3.3", "2.2.2.2"]);
}

#[tokio::test]
async fn model_usage_upserts_and_aggregates() {
    let dir = tempdir().unwrap();
    let db = Db::new(dir.path().join("metrics.db"));
    db.init().unwrap();

    db.record_usage("big-pickle", 10, 5, 0.0).await;
    db.record_usage("big-pickle", 1, 2, 0.0).await;
    db.record_usage("other-model", 3, 2, 0.25).await;

    let usage = db.load_all_usage().await;
    let keys: Vec<&String> = usage.keys().collect();
    assert_eq!(keys, vec!["big-pickle", "other-model"]);

    let big = &usage["big-pickle"];
    assert_eq!(big.requests, 2);
    assert_eq!(big.prompt_tokens, 11);
    assert_eq!(big.completion_tokens, 7);
    assert_eq!(big.total_tokens, 18);
    assert_eq!(big.estimated_cost_usd, 0.0);

    let other = &usage["other-model"];
    assert_eq!(other.requests, 1);
    assert_eq!(other.total_tokens, 5);
    assert_eq!(other.estimated_cost_usd, 0.25);
}

#[tokio::test]
async fn init_migrates_legacy_ip_history_without_city() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("legacy.db");
    {
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(
            r#"
            CREATE TABLE ip_history (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp DATETIME DEFAULT CURRENT_TIMESTAMP,
                ip TEXT NOT NULL,
                country TEXT,
                flag TEXT
            );
            INSERT INTO ip_history (ip, country, flag) VALUES ('1.2.3.4', 'US', 'flag');
            "#,
        )
        .unwrap();
    }

    let db = Db::new(path.clone());
    db.init().unwrap();
    db.init().unwrap(); // idempotent

    let conn = Connection::open(&path).unwrap();
    let has_city: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM pragma_table_info('ip_history') WHERE name = 'city'",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(has_city, 1);
    drop(conn);

    let recent = db.get_recent_ips(10).await;
    assert_eq!(recent.len(), 1);
    assert_eq!(recent[0].ip, "1.2.3.4");
    assert_eq!(recent[0].city, None);
    assert_eq!(recent[0].flag.as_deref(), Some("flag"));

    db.record_ip("5.6.7.8", "GB", "London", "🇬🇧").await;
    let recent = db.get_recent_ips(1).await;
    assert_eq!(recent[0].city.as_deref(), Some("London"));
}
