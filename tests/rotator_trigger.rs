//! Ported from `tests/test_rate_limits.py`: 429-triggered rotation with
//! cooldown, env gating and failure reset.

use std::path::Path;
use std::sync::Arc;

use serde_json::json;
use tempfile::tempdir;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use opencode_ip_rotator::client::ClientFactory;
use opencode_ip_rotator::config::Config;
use opencode_ip_rotator::db::Db;
use opencode_ip_rotator::proxy_pool::ProxyPool;
use opencode_ip_rotator::rotator::Rotator;

fn build_rotator(dir: &Path, modify: impl FnOnce(&mut Config)) -> Rotator {
    let mut config = Config::for_tests(dir);
    config.rotate_on_429 = true;
    config.rotate_on_429_cooldown = 30;
    config.is_docker = true;
    modify(&mut config);

    let db = Db::new(config.metrics_db_path.clone());
    db.init().unwrap();
    let pool = Arc::new(ProxyPool::new(
        config.proxy_list_file.clone(),
        dir.join("root-proxies.txt"),
        String::new(),
        String::new(),
        true,
    ));
    pool.load(true);
    let clients = ClientFactory::new().expect("client factory");
    Rotator::new(config, db, clients, pool)
}

fn success_mock() -> Mock {
    Mock::given(method("POST"))
        .and(path("/rotate"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "status": "success",
            "verified_ip": "1.2.3.4"
        })))
}

#[tokio::test]
async fn trigger_posts_rotate_and_reports_success() {
    let dir = tempdir().unwrap();
    let server = MockServer::start().await;
    success_mock().mount(&server).await;
    let rotator = build_rotator(dir.path(), |config| {
        config.warp_rotator_url = server.uri();
    });

    assert!(rotator.trigger_ip_rotation().await);
    let requests = server.received_requests().await.expect("recorded requests");
    assert_eq!(requests.len(), 1);
    assert_eq!(requests[0].method.as_str(), "POST");
    assert!(requests[0].url.path().ends_with("/rotate"));
}

#[tokio::test]
async fn trigger_cooldown_suppresses_duplicate_calls() {
    let dir = tempdir().unwrap();
    let server = MockServer::start().await;
    success_mock().mount(&server).await;
    let rotator = build_rotator(dir.path(), |config| {
        config.warp_rotator_url = server.uri();
    });

    assert!(rotator.trigger_ip_rotation().await);
    let calls_after_first = server.received_requests().await.unwrap().len();
    assert_eq!(calls_after_first, 1);
    assert!(!rotator.trigger_ip_rotation().await);
    assert_eq!(
        server.received_requests().await.unwrap().len(),
        calls_after_first
    );
}

#[tokio::test]
async fn trigger_disabled_by_config() {
    let dir = tempdir().unwrap();
    let server = MockServer::start().await;
    success_mock().mount(&server).await;
    let rotator = build_rotator(dir.path(), |config| {
        config.warp_rotator_url = server.uri();
        config.rotate_on_429 = false;
    });

    assert!(!rotator.trigger_ip_rotation().await);
    let requests = server.received_requests().await.unwrap();
    assert!(
        requests.is_empty(),
        "disabled trigger must not call /rotate"
    );
}

#[tokio::test]
async fn trigger_returns_false_when_rotator_unreachable() {
    let dir = tempdir().unwrap();
    let rotator = build_rotator(dir.path(), |config| {
        config.warp_rotator_url = "http://127.0.0.1:1".to_string();
    });
    assert!(!rotator.trigger_ip_rotation().await);
}

#[tokio::test]
async fn trigger_resets_cooldown_after_failure() {
    let dir = tempdir().unwrap();
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/rotate"))
        .respond_with(ResponseTemplate::new(500))
        .up_to_n_times(1)
        .mount(&server)
        .await;
    success_mock().mount(&server).await;
    let rotator = build_rotator(dir.path(), |config| {
        config.warp_rotator_url = server.uri();
    });

    assert!(!rotator.trigger_ip_rotation().await);
    // A failed trigger must not suppress the retry via cooldown.
    assert!(rotator.trigger_ip_rotation().await);
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 2);
}

#[tokio::test]
async fn trigger_forwards_rotator_token() {
    let dir = tempdir().unwrap();
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/rotate"))
        .and(wiremock::matchers::header("x-rotator-token", "s3cret"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "status": "success",
            "verified_ip": "1.2.3.4"
        })))
        .expect(1)
        .mount(&server)
        .await;
    let rotator = build_rotator(dir.path(), |config| {
        config.warp_rotator_url = server.uri();
        config.rotator_token = "s3cret".to_string();
    });

    assert!(rotator.trigger_ip_rotation().await);
    server.verify().await;
}
