//! Ported from `tests/test_server_routes.py` and `tests/test_rate_limits.py`:
//! proxy pool normalization, env/file loading, deduplication and round-robin.

use std::path::Path;

use tempfile::tempdir;

use opencode_ip_rotator::proxy_pool::ProxyPool;

fn docker_pool(dir: &Path, env_list: &str, custom_proxy: &str) -> ProxyPool {
    ProxyPool::new(
        dir.join("proxies.txt"),
        dir.join("root-proxies.txt"),
        env_list.to_string(),
        custom_proxy.to_string(),
        true,
    )
}

#[test]
fn proxy_pool_normalization() {
    assert_eq!(
        ProxyPool::normalize_proxy("1.2.3.4:8080"),
        "http://1.2.3.4:8080"
    );
    assert_eq!(
        ProxyPool::normalize_proxy("http://1.2.3.4:8080"),
        "http://1.2.3.4:8080"
    );
    assert_eq!(
        ProxyPool::normalize_proxy("socks5://1.2.3.4:1080"),
        "socks5://1.2.3.4:1080"
    );
    assert_eq!(
        ProxyPool::normalize_proxy("  proxy.local:3128  "),
        "http://proxy.local:3128"
    );
}

#[test]
fn env_list_is_loaded_and_rotated_round_robin() {
    let dir = tempdir().unwrap();
    let pool = docker_pool(dir.path(), "http://proxy1:8080,http://proxy2:8080", "");
    pool.load(true);
    assert_eq!(pool.size(), 2);
    assert_eq!(pool.next_outbound().as_deref(), Some("http://proxy1:8080"));
    assert_eq!(pool.next_outbound().as_deref(), Some("http://proxy2:8080"));
    assert_eq!(pool.next_outbound().as_deref(), Some("http://proxy1:8080"));
    assert_eq!(pool.size(), 2);
}

#[test]
fn file_loading_normalizes_and_deduplicates() {
    let dir = tempdir().unwrap();
    std::fs::write(
        dir.path().join("proxies.txt"),
        "# comment line\n\n1.2.3.4:8080\nhttp://1.2.3.4:8080\nsocks5://5.6.7.8:1080\n",
    )
    .unwrap();
    let pool = docker_pool(dir.path(), "http://9.9.9.9:3128,1.2.3.4:8080", "");
    pool.load(true);

    assert_eq!(pool.size(), 3);
    assert_eq!(
        pool.next_rotation_proxy().as_deref(),
        Some("http://1.2.3.4:8080")
    );
    assert_eq!(
        pool.next_rotation_proxy().as_deref(),
        Some("socks5://5.6.7.8:1080")
    );
    assert_eq!(
        pool.next_rotation_proxy().as_deref(),
        Some("http://9.9.9.9:3128")
    );
}

#[test]
fn pool_is_not_cleared_after_load() {
    // Regression: a dead branch emptied the pool on every load.
    let dir = tempdir().unwrap();
    let pool = docker_pool(dir.path(), "http://proxy1:8080,http://proxy2:8080", "");
    pool.load(true);
    assert_eq!(pool.size(), 2);
    let first = pool.next_outbound();
    assert_eq!(first.as_deref(), Some("http://proxy1:8080"));
    pool.load(false);
    assert_eq!(pool.size(), 2);
    let second = pool.next_outbound();
    assert_eq!(second.as_deref(), Some("http://proxy2:8080"));

    pool.load(true);
    assert_eq!(pool.size(), 2);
    assert_eq!(pool.next_outbound().as_deref(), Some("http://proxy1:8080"));
}

#[test]
fn root_proxy_file_is_read_when_present() {
    let dir = tempdir().unwrap();
    std::fs::write(dir.path().join("root-proxies.txt"), "10.0.0.1:8080\n").unwrap();
    let pool = docker_pool(dir.path(), "", "");
    pool.load(true);
    assert_eq!(pool.size(), 1);
    assert_eq!(
        pool.next_outbound().as_deref(),
        Some("http://10.0.0.1:8080")
    );
}

#[test]
fn custom_proxy_used_when_pool_empty_but_not_for_rotation() {
    let dir = tempdir().unwrap();
    let pool = docker_pool(dir.path(), "", "socks5://127.0.0.1:9050");
    pool.load(true);
    assert_eq!(
        pool.next_outbound().as_deref(),
        Some("socks5://127.0.0.1:9050")
    );
    assert_eq!(pool.next_rotation_proxy(), None);
}

#[test]
fn empty_docker_pool_without_custom_proxy_returns_none() {
    let dir = tempdir().unwrap();
    let pool = docker_pool(dir.path(), "", "");
    pool.load(true);
    assert_eq!(pool.size(), 0);
    assert_eq!(pool.next_outbound(), None);
}
