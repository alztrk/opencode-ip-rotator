//! Discovery and normalization of OpenCode's free model catalog.
//!
//! Periodically fetches `/models` and keeps only entries whose costs are all
//! zero (mirroring upstream's keyless-use rule).

use std::sync::{Arc, RwLock};
use std::time::Duration;

use serde_json::Value;
use tokio::sync::watch;

use crate::client::ClientFactory;
use crate::config::Config;

pub struct Discovery {
    models: RwLock<Vec<Value>>,
    config: Config,
    clients: ClientFactory,
}

impl Discovery {
    pub fn new(config: Config, clients: ClientFactory) -> Self {
        Self {
            models: RwLock::new(Vec::new()),
            config,
            clients,
        }
    }

    pub fn get_models(&self) -> Vec<Value> {
        self.models
            .read()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    /// Replace the model list (used by tests and the refresh loop).
    pub fn set_models(&self, models: Vec<Value>) {
        *self.models.write().unwrap_or_else(|e| e.into_inner()) = models;
    }

    pub fn default_model(&self) -> String {
        if !self.config.default_model_override.is_empty() {
            return self.config.default_model_override.clone();
        }
        {
            let models = self.models.read().unwrap_or_else(|e| e.into_inner());
            if let Some(first) = models.first() {
                if let Some(id) = first.get("id").and_then(Value::as_str) {
                    return id.to_string();
                }
            }
        }
        self.config.default_model.clone()
    }

    /// One refresh cycle. Returns true when a new non-empty catalog was stored.
    pub async fn refresh_once(&self) -> bool {
        let models = match self.fetch_free_models(&self.config.models_url).await {
            Ok(models) => models,
            Err(error) => {
                tracing::warn!(
                    "Auto-discovery failed ({error}); keeping {} last-known models.",
                    self.models.read().unwrap_or_else(|e| e.into_inner()).len()
                );
                return false;
            }
        };
        if models.is_empty() {
            tracing::warn!(
                "Auto-discovery returned 0 free models from {}; keeping existing list.",
                self.config.models_url
            );
            return false;
        }
        let count = models.len();
        *self.models.write().unwrap_or_else(|e| e.into_inner()) = models;
        tracing::info!("Auto-discovery refreshed: {count} free models available.");
        true
    }

    pub async fn fetch_free_models(&self, url: &str) -> anyhow::Result<Vec<Value>> {
        let client = self.clients.build(None)?;
        let user_agent = format!("opencode/latest/{}/cli", self.config.opencode_version);
        let response = client
            .get(url)
            .header("Accept", "application/json")
            .header("Authorization", "Bearer public")
            .header("User-Agent", user_agent)
            .timeout(Duration::from_secs(10))
            .send()
            .await?;
        let status = response.status();
        if !status.is_success() {
            anyhow::bail!("catalog endpoint returned HTTP {status}");
        }
        let payload: Value = response.json().await?;
        Ok(parse_free_models(&payload))
    }

    /// Spawn the background discovery worker. Refreshes immediately, then on
    /// the configured interval until shutdown fires.
    pub fn spawn(self: &Arc<Self>, mut shutdown: watch::Receiver<bool>) {
        let discovery = Arc::clone(self);
        tokio::spawn(async move {
            loop {
                let _ = discovery.refresh_once().await;
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(
                        discovery.config.model_discovery_interval.max(1),
                    )) => {}
                    _ = shutdown.changed() => {
                        if *shutdown.borrow() {
                            break;
                        }
                    }
                }
            }
            tracing::debug!("Model discovery worker stopped.");
        });
    }
}

fn zero_price(value: Option<&Value>) -> bool {
    matches!(value, Some(Value::Number(number)) if number.as_f64() == Some(0.0))
}

fn any_nonzero_price(value: &Value) -> bool {
    match value {
        Value::Object(map) => {
            for (key, item) in map {
                if key == "price" {
                    if let Value::Number(number) = item {
                        if number.as_f64() != Some(0.0) {
                            return true;
                        }
                    }
                } else if any_nonzero_price(item) {
                    return true;
                }
            }
            false
        }
        Value::Array(items) => items.iter().any(any_nonzero_price),
        _ => false,
    }
}

/// True when the catalog entry costs nothing across all modalities.
pub fn is_free_model(model: &Value) -> bool {
    let Some(cost) = model.get("cost").and_then(Value::as_object) else {
        return false;
    };
    let Some(text) = cost.get("text").and_then(Value::as_object) else {
        return false;
    };
    let Some(input_cost) = text.get("input").and_then(Value::as_object) else {
        return false;
    };
    let Some(output_cost) = text.get("output").and_then(Value::as_object) else {
        return false;
    };
    if !(zero_price(input_cost.get("price")) && zero_price(output_cost.get("price"))) {
        return false;
    }
    let cost_value = model.get("cost").expect("checked above");
    !any_nonzero_price(cost_value)
}

/// Filter a catalog payload, preserving each selected model record verbatim.
pub fn parse_free_models(payload: &Value) -> Vec<Value> {
    let Some(data) = payload.get("data").and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut free_models = Vec::new();
    let mut seen: Vec<String> = Vec::new();
    for model in data {
        let Some(model_id) = model.get("id").and_then(Value::as_str) else {
            continue;
        };
        if model_id.is_empty() || seen.iter().any(|id| id == model_id) {
            continue;
        }
        let allowed_type = match model.get("type") {
            None | Some(Value::Null) => true,
            Some(Value::String(t)) if t == "chat" => true,
            _ => false,
        };
        if !allowed_type || !is_free_model(model) {
            continue;
        }
        seen.push(model_id.to_string());
        free_models.push(model.clone());
    }
    free_models
}
