//! OpenCode IP Rotator & Proxy Server.
//!
//! A Rust port of the Python `opencode-ip-rotator` project:
//! - OpenCode-compatible proxy for `/v1/chat/completions`, `/v1/messages`
//!   and `/v1/responses`
//! - Dynamic discovery of the free model catalog (`/v1/models`)
//! - Cloudflare WARP IP rotation with health checks, periodic rotation and
//!   429/quota-triggered rotation
//! - SQLite IP history / usage metrics, Prometheus exposition and a dashboard

pub mod client;
pub mod config;
pub mod context;
pub mod db;
pub mod discovery;
pub mod metrics;
pub mod proxy_pool;
pub mod rotator;
pub mod routes;
pub mod server;
pub mod upstream;
pub mod watchdog;
