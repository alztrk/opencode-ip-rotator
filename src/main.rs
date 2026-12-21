//! Entry point for `opencode-ip-rotator`.
//!
//! Modes:
//! * `all` (default) — proxy server + WARP rotator + limit watchdog
//! * `proxy`         — proxy server + model discovery
//! * `rotator`       — WARP rotator + health checks + control HTTP (port 8001)

use std::process::ExitCode;
use std::time::Duration;

use anyhow::{anyhow, Context as _};
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tracing_subscriber::fmt::format::Writer;
use tracing_subscriber::fmt::time::FormatTime;
use tracing_subscriber::EnvFilter;

use opencode_ip_rotator::config::Config;
use opencode_ip_rotator::context::AppCtx;
use opencode_ip_rotator::server::{serve_proxy, serve_rotator};
use opencode_ip_rotator::watchdog::limit_watchdog;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    All,
    Proxy,
    Rotator,
}

impl Mode {
    fn parse(value: &str) -> Result<Self, String> {
        match value.trim().to_ascii_lowercase().as_str() {
            "all" => Ok(Self::All),
            "proxy" => Ok(Self::Proxy),
            "rotator" => Ok(Self::Rotator),
            other => Err(format!(
                "unknown mode '{other}' (expected one of: all, proxy, rotator)"
            )),
        }
    }
}

enum CliAction {
    Run(Mode),
    Help,
    Version,
}

fn usage() -> &'static str {
    "OpenCode IP Rotator & Proxy Server\n\
     \n\
     Usage:\n\
       opencode-ip-rotator [MODE] [OPTIONS]\n\
     \n\
     Modes:\n\
       all      Proxy server + WARP rotator + limit watchdog (default)\n\
       proxy    Proxy server + model discovery only\n\
       rotator  WARP rotator + health checks + control API only\n\
     \n\
     Options:\n\
       --mode <MODE>   Select run mode (all, proxy, rotator)\n\
       -h, --help      Show this help\n\
       -V, --version   Show version\n\
     \n\
     Environment:\n\
       PORT (default 8000), ROTATOR_PORT (default 8001), LOG_LEVEL, LOG_FORMAT=json\n\
       See README.md for the full list of configuration variables."
}

fn parse_args(args: &[String]) -> Result<CliAction, String> {
    let mut mode: Option<Mode> = None;
    let mut index = 0;
    while index < args.len() {
        let arg = args[index].as_str();
        match arg {
            "-h" | "--help" => return Ok(CliAction::Help),
            "-V" | "--version" => return Ok(CliAction::Version),
            "--mode" => {
                index += 1;
                let value = args
                    .get(index)
                    .ok_or_else(|| "--mode requires a value".to_string())?;
                if mode.is_some() {
                    return Err("mode was specified more than once".to_string());
                }
                mode = Some(Mode::parse(value)?);
            }
            other if other.starts_with("--mode=") => {
                if mode.is_some() {
                    return Err("mode was specified more than once".to_string());
                }
                mode = Some(Mode::parse(&other["--mode=".len()..])?);
            }
            other if other.starts_with('-') => {
                return Err(format!("unknown option: {other}"));
            }
            other => {
                if mode.is_some() {
                    return Err(format!("unexpected argument: {other}"));
                }
                mode = Some(Mode::parse(other)?);
            }
        }
        index += 1;
    }
    Ok(CliAction::Run(mode.unwrap_or(Mode::All)))
}

struct LocalTimer;

impl FormatTime for LocalTimer {
    fn format_time(&self, writer: &mut Writer<'_>) -> std::fmt::Result {
        write!(
            writer,
            "{}",
            chrono::Local::now().format("%Y-%m-%d %H:%M:%S")
        )
    }
}

fn log_filter() -> EnvFilter {
    let raw = std::env::var("LOG_LEVEL").unwrap_or_else(|_| "INFO".to_string());
    let level = match raw.trim().to_ascii_uppercase().as_str() {
        "TRACE" => "trace",
        "DEBUG" => "debug",
        "WARN" | "WARNING" => "warn",
        "ERROR" | "CRITICAL" | "FATAL" => "error",
        _ => "info",
    };
    EnvFilter::try_new(level).unwrap_or_else(|_| EnvFilter::new("info"))
}

fn init_logging() {
    let is_json = std::env::var("LOG_FORMAT")
        .map(|value| value.trim().eq_ignore_ascii_case("json"))
        .unwrap_or(false);
    let filter = log_filter();
    if is_json {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_timer(LocalTimer)
            .json()
            .flatten_event(true)
            .with_current_span(false)
            .with_span_list(false)
            .with_ansi(false)
            .try_init();
    } else {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(filter)
            .with_timer(LocalTimer)
            .with_ansi(false)
            .with_target(true)
            .try_init();
    }
}

async fn wait_for_shutdown(mut rx: watch::Receiver<bool>) {
    if *rx.borrow() {
        return;
    }
    loop {
        if rx.changed().await.is_err() {
            break;
        }
        if *rx.borrow() {
            break;
        }
    }
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut terminate = match signal(SignalKind::terminate()) {
            Ok(stream) => stream,
            Err(_) => {
                let _ = tokio::signal::ctrl_c().await;
                return;
            }
        };
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = terminate.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

async fn run(mode: Mode) -> anyhow::Result<()> {
    if mode == Mode::Rotator {
        opencode_ip_rotator::rotator::elevate();
    }
    let config = Config::from_env();
    let proxy_port = config.port;
    let rotator_port = config.rotator_port;
    let ctx = AppCtx::new(config).await?;
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut background_tasks: Vec<JoinHandle<()>> = Vec::new();

    // Initial public IP lookup (the proxy-only mode skips it).
    if mode != Mode::Proxy {
        let initial_ip = ctx.rotator.get_public_ip().await;
        let shown = initial_ip.as_deref().unwrap_or("Unknown");
        if mode == Mode::Rotator {
            tracing::info!("Starting IP Rotator Node... Initial Verified Public IP: {shown}");
            if initial_ip.is_some() {
                ctx.rotator.set_current_ip(initial_ip);
            }
        } else {
            tracing::info!(
                "Starting OpenCode IP Rotator & Proxy Server (initial public IP: {shown})"
            );
        }
    }

    // Bind the proxy listener up front when this mode serves the proxy.
    let proxy_listener = if mode != Mode::Rotator {
        Some(
            TcpListener::bind(("0.0.0.0", proxy_port))
                .await
                .with_context(|| format!("binding proxy server on 0.0.0.0:{proxy_port}"))?,
        )
    } else {
        None
    };

    if mode != Mode::Proxy {
        // Rotator control HTTP listener (port 8001). Failure is non-fatal, as
        // in the Python unified/rotator entry points.
        match TcpListener::bind(("0.0.0.0", rotator_port)).await {
            Ok(listener) => {
                ctx.rotator.set_http_server_started(true);
                let rotator_ctx = ctx.clone();
                let shutdown = wait_for_shutdown(shutdown_rx.clone());
                background_tasks.push(tokio::spawn(async move {
                    if let Err(error) = serve_rotator(listener, rotator_ctx.clone(), shutdown).await
                    {
                        tracing::error!("Rotator HTTP listener error: {error}");
                    }
                    rotator_ctx.rotator.set_http_server_started(false);
                }));
                tracing::info!("Rotator HTTP control listener started on 0.0.0.0:{rotator_port}");
            }
            Err(error) => {
                tracing::error!(
                    "Failed to start rotator HTTP listener on 0.0.0.0:{rotator_port}: {error}"
                );
            }
        }

        // Health-check monitor.
        {
            let rotator = ctx.rotator.clone();
            let rx = shutdown_rx.clone();
            background_tasks.push(tokio::spawn(async move {
                rotator.health_check_loop(rx).await;
            }));
        }
        // Periodic rotation loop.
        {
            let rotator = ctx.rotator.clone();
            let rx = shutdown_rx.clone();
            background_tasks.push(tokio::spawn(async move {
                rotator.periodic_rotation_loop(rx).await;
            }));
        }
    }

    if mode != Mode::Rotator {
        // Background model catalog discovery/refresh.
        ctx.discovery.spawn(shutdown_rx.clone());
    }

    if mode == Mode::All {
        // Free-tier limit watchdog.
        let watchdog_ctx = ctx.clone();
        let rx = shutdown_rx.clone();
        background_tasks.push(tokio::spawn(async move {
            limit_watchdog(watchdog_ctx, rx).await;
        }));
    }

    // Signal watcher: flips the shutdown flag on Ctrl+C / SIGTERM.
    let signal_handle = {
        let tx = shutdown_tx.clone();
        tokio::spawn(async move {
            shutdown_signal().await;
            tracing::warn!("Shutdown signal received, shutting down...");
            let _ = tx.send(true);
        })
    };

    let serve_result: anyhow::Result<()> = if let Some(listener) = proxy_listener {
        tracing::info!("Starting proxy HTTP server on 0.0.0.0:{proxy_port}");
        let proxy_ctx = ctx.clone();
        let shutdown = wait_for_shutdown(shutdown_rx.clone());
        match serve_proxy(listener, proxy_ctx, shutdown).await {
            Ok(()) => Ok(()),
            Err(error) => Err(anyhow!("proxy server error: {error}")),
        }
    } else {
        wait_for_shutdown(shutdown_rx.clone()).await;
        Ok(())
    };

    // Ensure background loops stop even if the server exited on its own.
    let _ = shutdown_tx.send(true);
    let drain = async {
        for handle in background_tasks {
            let _ = handle.await;
        }
    };
    let _ = tokio::time::timeout(Duration::from_secs(5), drain).await;
    signal_handle.abort();

    match mode {
        Mode::All => {
            tracing::info!("Shutting down OpenCode IP Rotator & Proxy Server...");
            ctx.rotator.cleanup_warp().await;
        }
        Mode::Rotator => {
            tracing::info!("Shutting down Rotator...");
            ctx.rotator.cleanup_warp().await;
        }
        Mode::Proxy => {}
    }
    if mode != Mode::Rotator {
        tracing::info!("OpenCode IP Rotator Server stopped.");
    }

    serve_result
}

fn main() -> ExitCode {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match parse_args(&args) {
        Ok(CliAction::Help) => {
            println!("{}", usage());
            ExitCode::SUCCESS
        }
        Ok(CliAction::Version) => {
            println!("{} {}", env!("CARGO_PKG_NAME"), env!("CARGO_PKG_VERSION"));
            ExitCode::SUCCESS
        }
        Err(message) => {
            eprintln!("error: {message}\n\n{}", usage());
            ExitCode::from(2)
        }
        Ok(CliAction::Run(mode)) => {
            init_logging();
            let runtime = match tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
            {
                Ok(runtime) => runtime,
                Err(error) => {
                    eprintln!("failed to start async runtime: {error}");
                    return ExitCode::FAILURE;
                }
            };
            match runtime.block_on(run(mode)) {
                Ok(()) => ExitCode::SUCCESS,
                Err(error) => {
                    tracing::error!("Fatal error: {error:#}");
                    ExitCode::FAILURE
                }
            }
        }
    }
}
