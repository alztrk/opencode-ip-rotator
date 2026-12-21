//! Integration smoke test against a running proxy server.
//!
//! Mirrors the original `test.py`: checks `/health`, `/v1/models`, `/metrics`
//! and (when models are available) non-streaming/streaming chat completions,
//! Anthropic messages and OpenAI responses requests.

use std::time::Duration;

use reqwest::header::{AUTHORIZATION, USER_AGENT};
use reqwest::Client;
use serde_json::{json, Value};

use opencode_ip_rotator::client::ClientFactory;

fn log(message: &str, status: &str) {
    println!("[{status}] {message}");
}

fn base_url() -> String {
    std::env::var("PROXY_URL")
        .unwrap_or_else(|_| "http://127.0.0.1:8000".to_string())
        .trim()
        .trim_end_matches('/')
        .to_string()
}

async fn check_server_reachable(client: &Client, base: &str) -> bool {
    log(
        &format!("Checking proxy server at {base} (GET /health)..."),
        "INFO",
    );
    match client
        .get(format!("{base}/health"))
        .header(USER_AGENT, "OpenCode-Tester/1.0")
        .timeout(Duration::from_secs(5))
        .send()
        .await
    {
        Ok(response) if response.status().as_u16() == 200 => {
            log("Server is reachable.", "OK");
            true
        }
        Ok(response) => {
            log(
                &format!(
                    "FAILED to reach server at {base}: HTTP {}",
                    response.status().as_u16()
                ),
                "ERROR",
            );
            false
        }
        Err(error) => {
            log(
                &format!("FAILED to reach server at {base}: {error}"),
                "ERROR",
            );
            false
        }
    }
}

fn print_unreachable_hint(base: &str) {
    println!();
    println!("  The proxy server does not appear to be running. Start it first,");
    println!("  in a separate terminal, from the project root:");
    println!();
    println!("      cargo run --release -- proxy");
    println!();
    println!("  Then re-run:  cargo run --release --bin smoke-test");
    println!();
    println!("  If the server listens elsewhere, point this script at it:");
    println!("      set PROXY_URL=http://127.0.0.1:<PORT>   (Windows cmd)");
    println!("      $env:PROXY_URL='http://127.0.0.1:<PORT>' (PowerShell)");
    println!("  (currently configured: {base})");
    println!();
}

async fn test_models_endpoint(client: &Client, base: &str) -> Vec<String> {
    log(
        "Testing GET /v1/models (Dynamic Model Discovery)...",
        "INFO",
    );
    let response = client
        .get(format!("{base}/v1/models"))
        .header(USER_AGENT, "OpenCode-Tester/1.0")
        .timeout(Duration::from_secs(10))
        .send()
        .await;
    match response {
        Ok(response) if response.status().as_u16() == 200 => match response.json::<Value>().await {
            Ok(data) => {
                let models: Vec<String> = data
                    .get("data")
                    .and_then(Value::as_array)
                    .map(|items| {
                        items
                            .iter()
                            .filter_map(|model| {
                                model
                                    .get("id")
                                    .and_then(Value::as_str)
                                    .map(ToOwned::to_owned)
                            })
                            .collect()
                    })
                    .unwrap_or_default();
                let preview: Vec<&str> = models.iter().take(3).map(String::as_str).collect();
                log(
                    &format!(
                        "SUCCESS: Fetched {} active model(s): {}...",
                        models.len(),
                        preview.join(", ")
                    ),
                    "OK",
                );
                models
            }
            Err(error) => {
                log(&format!("FAILED to fetch models: {error}"), "ERROR");
                Vec::new()
            }
        },
        Ok(response) => {
            log(
                &format!(
                    "FAILED to fetch models: HTTP {}",
                    response.status().as_u16()
                ),
                "ERROR",
            );
            Vec::new()
        }
        Err(error) => {
            log(&format!("FAILED to fetch models: {error}"), "ERROR");
            Vec::new()
        }
    }
}

async fn test_metrics_endpoint(client: &Client, base: &str, last_metrics: &mut Value) -> bool {
    log(
        "Testing GET /metrics (Observability & Location Data)...",
        "INFO",
    );
    let response = client
        .get(format!("{base}/metrics"))
        .header(USER_AGENT, "OpenCode-Tester/1.0")
        .timeout(Duration::from_secs(10))
        .send()
        .await;
    match response {
        Ok(response) if response.status().as_u16() == 200 => match response.json::<Value>().await {
            Ok(data) => {
                *last_metrics = data.clone();
                let ip = data
                    .get("verified_public_ip")
                    .and_then(Value::as_str)
                    .unwrap_or("Unknown");
                let country = data
                    .get("location")
                    .and_then(|location| location.get("country"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                log(
                    &format!("SUCCESS: Verified Public IP: {ip} ({country})"),
                    "OK",
                );
                true
            }
            Err(error) => {
                log(&format!("FAILED to fetch metrics: {error}"), "ERROR");
                false
            }
        },
        Ok(response) => {
            log(
                &format!(
                    "FAILED to fetch metrics: HTTP {}",
                    response.status().as_u16()
                ),
                "ERROR",
            );
            false
        }
        Err(error) => {
            log(&format!("FAILED to fetch metrics: {error}"), "ERROR");
            false
        }
    }
}

async fn test_completion_request(client: &Client, base: &str, model_name: &str) -> bool {
    log(
        &format!("Testing POST /v1/chat/completions (Model: {model_name})..."),
        "INFO",
    );
    let payload = json!({
        "model": model_name,
        "messages": [{"role": "user", "content": "Say hello in 3 words."}],
        "stream": false,
    });
    let response = client
        .post(format!("{base}/v1/chat/completions"))
        .header(AUTHORIZATION, "Bearer public")
        .json(&payload)
        .timeout(Duration::from_secs(30))
        .send()
        .await;
    match response {
        Ok(response) if response.status().as_u16() == 200 => match response.json::<Value>().await {
            Ok(data) => {
                let content = data
                    .get("choices")
                    .and_then(Value::as_array)
                    .and_then(|choices| choices.first())
                    .and_then(|choice| choice.get("message"))
                    .and_then(|message| message.get("content"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                log(
                    &format!("SUCCESS: Model Response -> '{}'", content.trim()),
                    "OK",
                );
                true
            }
            Err(error) => {
                log(&format!("FAILED completion request: {error}"), "ERROR");
                false
            }
        },
        Ok(response) => {
            log(
                &format!(
                    "FAILED completion request: HTTP {}",
                    response.status().as_u16()
                ),
                "ERROR",
            );
            false
        }
        Err(error) => {
            log(&format!("FAILED completion request: {error}"), "ERROR");
            false
        }
    }
}

async fn test_messages_endpoint(client: &Client, base: &str, model_name: &str) -> bool {
    log(
        &format!("Testing POST /v1/messages (Anthropic format, Model: {model_name})..."),
        "INFO",
    );
    let payload = json!({
        "model": model_name,
        "messages": [{"role": "user", "content": "Say hello in 3 words."}],
        "stream": false,
        "max_tokens": 100,
    });
    let response = client
        .post(format!("{base}/v1/messages"))
        .header("x-api-key", "public")
        .header("anthropic-version", "2023-06-01")
        .json(&payload)
        .timeout(Duration::from_secs(30))
        .send()
        .await;
    match response {
        Ok(response) if response.status().as_u16() == 200 => match response.json::<Value>().await {
            Ok(data) => {
                let content = data
                    .get("content")
                    .and_then(Value::as_array)
                    .and_then(|blocks| blocks.first())
                    .and_then(|block| block.get("text"))
                    .and_then(Value::as_str)
                    .unwrap_or("");
                log(
                    &format!("SUCCESS: Anthropic Response -> '{}'", content.trim()),
                    "OK",
                );
                true
            }
            Err(error) => {
                log(&format!("FAILED messages request: {error}"), "ERROR");
                false
            }
        },
        Ok(response) => {
            log(
                &format!(
                    "FAILED messages request: HTTP {}",
                    response.status().as_u16()
                ),
                "ERROR",
            );
            false
        }
        Err(error) => {
            log(&format!("FAILED messages request: {error}"), "ERROR");
            false
        }
    }
}

async fn test_responses_endpoint(client: &Client, base: &str, model_name: &str) -> bool {
    log(
        &format!("Testing POST /v1/responses (Responses API, Model: {model_name})..."),
        "INFO",
    );
    let payload = json!({
        "model": model_name,
        "input": "Say hello in 3 words.",
    });
    let response = client
        .post(format!("{base}/v1/responses"))
        .header(AUTHORIZATION, "Bearer public")
        .json(&payload)
        .timeout(Duration::from_secs(30))
        .send()
        .await;
    match response {
        Ok(response) if response.status().as_u16() == 200 => match response.json::<Value>().await {
            Ok(_) => {
                log("SUCCESS: Responses API got status 200", "OK");
                true
            }
            Err(error) => {
                log(&format!("FAILED responses request: {error}"), "ERROR");
                false
            }
        },
        Ok(response) => {
            log(
                &format!(
                    "FAILED responses request: HTTP {}",
                    response.status().as_u16()
                ),
                "ERROR",
            );
            false
        }
        Err(error) => {
            log(&format!("FAILED responses request: {error}"), "ERROR");
            false
        }
    }
}

async fn test_streaming_completion(client: &Client, base: &str, model_name: &str) -> bool {
    log(
        &format!("Testing POST /v1/chat/completions with stream=True (Model: {model_name})..."),
        "INFO",
    );
    let payload = json!({
        "model": model_name,
        "messages": [{"role": "user", "content": "Count from 1 to 5."}],
        "stream": true,
    });
    let response = client
        .post(format!("{base}/v1/chat/completions"))
        .header(AUTHORIZATION, "Bearer public")
        .json(&payload)
        .timeout(Duration::from_secs(30))
        .send()
        .await;
    match response {
        Ok(response) if response.status().as_u16() == 200 => match response.text().await {
            Ok(text) => {
                let chunks = text.lines().filter(|line| !line.trim().is_empty()).count();
                log(
                    &format!("SUCCESS: Stream completed cleanly with {chunks} stream data lines."),
                    "OK",
                );
                true
            }
            Err(error) => {
                log(
                    &format!("FAILED streaming completion request: {error}"),
                    "ERROR",
                );
                false
            }
        },
        Ok(response) => {
            log(
                &format!(
                    "FAILED streaming completion request: HTTP {}",
                    response.status().as_u16()
                ),
                "ERROR",
            );
            false
        }
        Err(error) => {
            log(
                &format!("FAILED streaming completion request: {error}"),
                "ERROR",
            );
            false
        }
    }
}

#[tokio::main]
async fn main() {
    let proxy_url = base_url();
    println!("{}", "=".repeat(60));
    println!("    OpenCode IP Rotator & Proxy Integration Test (smoke-test)");
    println!("{}", "=".repeat(60));

    let factory = match ClientFactory::new() {
        Ok(factory) => factory,
        Err(error) => {
            log(
                &format!("FAILED to initialize HTTP client: {error}"),
                "ERROR",
            );
            std::process::exit(1);
        }
    };
    let client = match factory.build(None) {
        Ok(client) => client,
        Err(error) => {
            log(
                &format!("FAILED to initialize HTTP client: {error}"),
                "ERROR",
            );
            std::process::exit(1);
        }
    };

    if !check_server_reachable(&client, &proxy_url).await {
        print_unreachable_hint(&proxy_url);
        println!("{}", "=".repeat(60));
        println!(" Aborted: proxy server unreachable (see hint above).");
        println!("{}", "=".repeat(60));
        std::process::exit(1);
    }

    let models = test_models_endpoint(&client, &proxy_url).await;
    let mut last_metrics = Value::Null;
    let metrics_ok = test_metrics_endpoint(&client, &proxy_url, &mut last_metrics).await;

    let mut results: Vec<bool> = vec![!models.is_empty(), metrics_ok];
    if let Some(first_model) = models.first() {
        results.push(test_completion_request(&client, &proxy_url, first_model).await);
        results.push(test_streaming_completion(&client, &proxy_url, first_model).await);
        results.push(test_messages_endpoint(&client, &proxy_url, first_model).await);
        results.push(test_responses_endpoint(&client, &proxy_url, first_model).await);
    }

    println!("{}", "=".repeat(60));
    if results.iter().all(|result| *result) {
        println!(" All Diagnostic Tests Completed! (all passed)");
        println!("{}", "=".repeat(60));
    } else {
        let passed = results.iter().filter(|result| **result).count();
        println!(
            " Completed with failures: {passed}/{} checks passed.",
            results.len()
        );
        if results.len() > 2 && !results[2..].iter().all(|result| *result) {
            println!();
            println!("  NOTE: completion requests failing with HTTP 429 usually means the");
            println!("  free-tier daily quota for your current egress IP is exhausted");
            println!("  (quota is per public IP and resets at 00:00 UTC). The proxy can");
            println!("  only recover by rotating the egress IP:");
            println!("    - install Cloudflare WARP (free, native — no Docker needed)");
            println!("      and run the server from an Administrator terminal, or");
            println!("    - add outbound proxies to proxies.txt.");
            println!("  (Toggling a public VPN usually does not help: shared VPN exit");
            println!("   IPs have their daily quota exhausted by other users.)");
            let ip = last_metrics
                .get("verified_public_ip")
                .and_then(Value::as_str)
                .unwrap_or("Unknown");
            let proxies = last_metrics
                .get("outbound_proxy_count")
                .map(|value| value.to_string())
                .unwrap_or_else(|| "?".to_string());
            println!("  Current verified IP: {ip} | outbound proxies loaded: {proxies}");
        }
        println!("{}", "=".repeat(60));
        std::process::exit(1);
    }
}
