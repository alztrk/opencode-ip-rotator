//! In-memory counters plus Prometheus exposition.

use std::sync::atomic::{AtomicU64, Ordering};

use prometheus::{
    Encoder, HistogramOpts, HistogramVec, IntCounterVec, IntGauge, Opts, Registry, TextEncoder,
};

#[derive(Debug)]
pub struct Metrics {
    total_requests: AtomicU64,
    successful_requests: AtomicU64,
    rate_limited_requests: AtomicU64,
    failed_requests: AtomicU64,

    registry: Registry,
    requests_total: IntCounterVec,
    requests_success: IntCounterVec,
    requests_rate_limited: IntCounterVec,
    request_duration: HistogramVec,
    active_flows: IntGauge,
    warp_health: IntGauge,
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

impl Metrics {
    pub fn new() -> Self {
        let registry = Registry::new();

        let requests_total = IntCounterVec::new(
            Opts::new("proxy_requests_total", "Total proxied requests"),
            &["model", "endpoint"],
        )
        .expect("valid metric");
        let requests_success = IntCounterVec::new(
            Opts::new("proxy_requests_success", "Successful proxied requests"),
            &["model"],
        )
        .expect("valid metric");
        let requests_rate_limited = IntCounterVec::new(
            Opts::new("proxy_requests_rate_limited", "Rate-limited requests"),
            &["model"],
        )
        .expect("valid metric");
        let request_duration = HistogramVec::new(
            HistogramOpts::new(
                "proxy_request_duration_seconds",
                "Request duration in seconds",
            )
            .buckets(vec![0.1, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0, 60.0, 120.0]),
            &["model", "endpoint"],
        )
        .expect("valid metric");
        let active_flows =
            IntGauge::new("proxy_active_flows", "Active in-flight streaming requests")
                .expect("valid metric");
        let warp_health = IntGauge::new(
            "proxy_warp_health",
            "WARP rotator health status (1=healthy, 0=unhealthy)",
        )
        .expect("valid metric");

        for collector in [
            Box::new(requests_total.clone()) as Box<dyn prometheus::core::Collector>,
            Box::new(requests_success.clone()),
            Box::new(requests_rate_limited.clone()),
            Box::new(request_duration.clone()),
            Box::new(active_flows.clone()),
            Box::new(warp_health.clone()),
        ] {
            registry.register(collector).expect("metric registration");
        }

        Self {
            total_requests: AtomicU64::new(0),
            successful_requests: AtomicU64::new(0),
            rate_limited_requests: AtomicU64::new(0),
            failed_requests: AtomicU64::new(0),
            registry,
            requests_total,
            requests_success,
            requests_rate_limited,
            request_duration,
            active_flows,
            warp_health,
        }
    }

    pub fn inc_total(&self) {
        self.total_requests.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_successful(&self) {
        self.successful_requests.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_rate_limited(&self) {
        self.rate_limited_requests.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_failed(&self) {
        self.failed_requests.fetch_add(1, Ordering::Relaxed);
    }

    pub fn total_requests(&self) -> u64 {
        self.total_requests.load(Ordering::Relaxed)
    }

    pub fn successful_requests(&self) -> u64 {
        self.successful_requests.load(Ordering::Relaxed)
    }

    pub fn rate_limited_requests(&self) -> u64 {
        self.rate_limited_requests.load(Ordering::Relaxed)
    }

    pub fn failed_requests(&self) -> u64 {
        self.failed_requests.load(Ordering::Relaxed)
    }

    pub fn inc_request_total(&self, model: &str, endpoint: &str) {
        self.requests_total
            .with_label_values(&[model, endpoint])
            .inc();
    }

    pub fn inc_request_success(&self, model: &str) {
        self.requests_success.with_label_values(&[model]).inc();
    }

    pub fn inc_request_rate_limited(&self, model: &str) {
        self.requests_rate_limited.with_label_values(&[model]).inc();
    }

    pub fn observe_duration(&self, model: &str, endpoint: &str, seconds: f64) {
        self.request_duration
            .with_label_values(&[model, endpoint])
            .observe(seconds);
    }

    pub fn flow_started(&self) {
        self.active_flows.inc();
    }

    pub fn flow_finished(&self) {
        self.active_flows.dec();
    }

    pub fn set_warp_health(&self, healthy: bool) {
        self.warp_health.set(if healthy { 1 } else { 0 });
    }

    pub fn active_flows(&self) -> i64 {
        self.active_flows.get()
    }

    /// Render the Prometheus text exposition format.
    pub fn render(&self) -> String {
        let encoder = TextEncoder::new();
        let mut buffer = Vec::new();
        if let Err(error) = encoder.encode(&self.registry.gather(), &mut buffer) {
            tracing::error!("Failed to encode Prometheus metrics: {error}");
            return String::new();
        }
        String::from_utf8_lossy(&buffer).into_owned()
    }
}
