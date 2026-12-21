//! Centralized configuration, loaded from environment variables.

use std::env;
use std::path::{Path, PathBuf};

fn env_string(name: &str, default: &str) -> String {
    env::var(name).unwrap_or_else(|_| default.to_string())
}

fn env_u64(name: &str, default: u64) -> u64 {
    env::var(name)
        .ok()
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(default)
}

fn env_u32(name: &str, default: u32) -> u32 {
    env::var(name)
        .ok()
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(default)
}

fn env_u16(name: &str, default: u16) -> u16 {
    env::var(name)
        .ok()
        .and_then(|value| value.trim().parse().ok())
        .unwrap_or(default)
}

fn env_bool(name: &str, default: bool) -> bool {
    match env::var(name) {
        Ok(value) => !matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "0" | "false" | "no" | "off" | ""
        ),
        Err(_) => default,
    }
}

/// True when running inside a Docker container.
pub fn is_docker() -> bool {
    Path::new("/.dockerenv").exists()
}

/// Default data directory: `/app/data` in Docker, `./data` otherwise.
pub fn default_data_dir() -> PathBuf {
    if is_docker() {
        PathBuf::from("/app/data")
    } else {
        env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("."))
            .join("data")
    }
}

#[derive(Clone, Debug)]
pub struct Config {
    pub port: u16,
    pub rotator_port: u16,

    // Upstream targets
    pub chat_completions_url: String,
    pub responses_url: String,
    pub anthropic_messages_url: String,
    pub models_url: String,

    // OpenCode client identity
    pub opencode_channel: String,
    pub opencode_version: String,
    pub opencode_client_name: String,
    pub opencode_workspace: String,

    // Operational settings
    pub default_model: String,
    pub default_model_override: String,
    pub model_discovery_interval: u64,
    pub stream_timeout: u64,
    pub metrics_db_path: PathBuf,
    pub proxy_list_file: PathBuf,
    pub proxy_list_env: String,
    pub custom_outbound_proxy: String,
    pub require_outbound_proxy: bool,
    pub cors_allow_origins: Vec<String>,

    // Rotation
    pub warp_rotator_url: String,
    pub rotator_token: String,
    pub rotate_on_429: bool,
    pub rotate_on_429_cooldown: u64,
    pub warp_check_endpoint: String,
    pub warp_check_interval: u64,
    pub warp_rotation_interval: u64,
    pub warp_retry_delay: u64,
    pub warp_max_retries: u32,
    pub auto_recycle_threshold: u64,
    pub limit_watchdog_interval: u64,

    pub is_docker: bool,
}

impl Config {
    pub fn from_env() -> Self {
        let zen_base = env_string(
            "OPENCODE_ZEN_TARGET_BASE",
            "https://opencode.ai/inference/openai/v1",
        );
        let data_dir = default_data_dir();

        Self {
            port: env_u16("PORT", 8000),
            rotator_port: env_u16("ROTATOR_PORT", 8001),
            chat_completions_url: format!("{}/chat/completions", zen_base.trim_end_matches('/')),
            responses_url: format!("{}/responses", zen_base.trim_end_matches('/')),
            anthropic_messages_url: env_string(
                "OPENCODE_ANTHROPIC_URL",
                "https://opencode.ai/inference/anthropic/v1/messages",
            ),
            models_url: env_string(
                "OPENCODE_MODELS_URL",
                "https://opencode.ai/inference/v1/models",
            ),
            opencode_channel: env_string("OPENCODE_CLIENT_CHANNEL", "latest"),
            opencode_version: env_string("OPENCODE_CLIENT_VERSION", "2.5.1"),
            opencode_client_name: env_string("OPENCODE_CLIENT_NAME", "cli"),
            opencode_workspace: env_string("OPENCODE_FREE_WORKSPACE", "/workspace"),
            default_model: env_string("DEFAULT_MODEL", "big-pickle"),
            default_model_override: env_string("OPENCODE_DEFAULT_MODEL", "").trim().to_string(),
            model_discovery_interval: env_u64("MODEL_DISCOVERY_INTERVAL", 300),
            stream_timeout: env_u64("STREAM_TIMEOUT", 600),
            metrics_db_path: env::var_os("METRICS_DB_PATH")
                .map(PathBuf::from)
                .unwrap_or_else(|| data_dir.join("metrics.db")),
            proxy_list_file: env::var_os("PROXY_LIST_FILE")
                .map(PathBuf::from)
                .unwrap_or_else(|| data_dir.join("proxies.txt")),
            proxy_list_env: env_string("PROXY_LIST", "").trim().to_string(),
            custom_outbound_proxy: env_string("CUSTOM_OUTBOUND_PROXY", "").trim().to_string(),
            require_outbound_proxy: env_bool("REQUIRE_OUTBOUND_PROXY", false),
            cors_allow_origins: env_string("CORS_ALLOW_ORIGINS", "")
                .split(',')
                .map(str::trim)
                .filter(|origin| !origin.is_empty())
                .map(ToOwned::to_owned)
                .collect(),
            warp_rotator_url: env_string("WARP_ROTATOR_URL", "http://warp-rotator:8001"),
            rotator_token: env_string("ROTATOR_TOKEN", "").trim().to_string(),
            rotate_on_429: env_bool("ROTATE_ON_429", true),
            rotate_on_429_cooldown: env_u64("ROTATE_ON_429_COOLDOWN", 30),
            warp_check_endpoint: env_string("WARP_CHECK_ENDPOINT", "https://opencode.ai"),
            warp_check_interval: env_u64("WARP_CHECK_INTERVAL", 15),
            warp_rotation_interval: env_u64("WARP_ROTATION_INTERVAL", 300),
            warp_retry_delay: env_u64("WARP_RETRY_DELAY", 3),
            warp_max_retries: env_u32("WARP_MAX_RETRIES", 5),
            auto_recycle_threshold: env_u64("AUTO_RECYCLE_THRESHOLD", 50),
            limit_watchdog_interval: env_u64("LIMIT_WATCHDOG_INTERVAL", 3),
            is_docker: is_docker(),
        }
    }

    /// Root-level `proxies.txt` next to the working directory, if any.
    pub fn root_proxy_file(&self) -> PathBuf {
        env::current_dir()
            .unwrap_or_else(|_| PathBuf::from("."))
            .join("proxies.txt")
    }

    /// A config suitable for unit tests (no environment coupling for paths).
    pub fn for_tests(data_dir: &Path) -> Self {
        let mut config = Self::from_env();
        config.metrics_db_path = data_dir.join("metrics.db");
        config.proxy_list_file = data_dir.join("proxies.txt");
        config.proxy_list_env = String::new();
        config.custom_outbound_proxy = String::new();
        config.require_outbound_proxy = false;
        config.cors_allow_origins.clear();
        config
    }
}
