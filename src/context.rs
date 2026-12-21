//! Shared application context: config, metrics, DB, discovery, rotator, pool.

use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use anyhow::Context as AnyhowContext;

use crate::client::ClientFactory;
use crate::config::Config;
use crate::db::Db;
use crate::discovery::Discovery;
use crate::metrics::Metrics;
use crate::proxy_pool::ProxyPool;
use crate::rotator::Rotator;

pub struct AppCtx {
    pub config: Config,
    pub metrics: Arc<Metrics>,
    pub db: Db,
    pub discovery: Arc<Discovery>,
    pub rotator: Arc<Rotator>,
    pub proxy_pool: Arc<ProxyPool>,
    pub clients: ClientFactory,
    pub startup_time: SystemTime,
}

pub type SharedCtx = Arc<AppCtx>;

impl AppCtx {
    pub async fn new(config: Config) -> anyhow::Result<SharedCtx> {
        let clients = ClientFactory::new().context("initializing TLS client factory")?;
        let db = Db::new(config.metrics_db_path.clone());
        db.init().context("initializing metrics database")?;

        let proxy_pool = Arc::new(ProxyPool::new(
            config.proxy_list_file.clone(),
            config.root_proxy_file(),
            config.proxy_list_env.clone(),
            config.custom_outbound_proxy.clone(),
            config.is_docker,
        ));
        proxy_pool.load(true);

        let discovery = Arc::new(Discovery::new(config.clone(), clients.clone()));
        let rotator = Arc::new(Rotator::new(
            config.clone(),
            db.clone(),
            clients.clone(),
            proxy_pool.clone(),
        ));

        Ok(Arc::new(Self {
            config,
            metrics: Arc::new(Metrics::new()),
            db,
            discovery,
            rotator,
            proxy_pool,
            clients,
            startup_time: SystemTime::now(),
        }))
    }

    pub fn uptime_seconds(&self) -> u64 {
        self.startup_time
            .elapsed()
            .map(|duration| duration.as_secs())
            .unwrap_or_else(|_| {
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map(|d| d.as_secs())
                    .unwrap_or(0)
            })
    }
}
