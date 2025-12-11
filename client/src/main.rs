use std::time::Duration;

use anyhow::Context;
use chrono::Utc;
use lanmon_common::{
    ClientInfo, HeartbeatRequest, PluginResult, PluginStatus, RegisterRequest,
};
use mdns_sd::{ServiceDaemon, ServiceEvent};
use serde::Deserialize;
use tracing::{info, warn};

const SERVICE_TYPE: &str = "_lanmon._tcp.local.";

#[derive(Debug, Clone, Deserialize)]
struct PluginConfig {
    id: String,
    command: String,
    #[serde(default)]
    args: Vec<String>,
    #[serde(default = "default_plugin_timeout_secs")]
    timeout_secs: u64,
}

fn default_plugin_timeout_secs() -> u64 {
    5
}

struct ServerEndpoint {
    base_url: String, // e.g. "http://192.168.1.10:8800"
}

fn init_tracing() {
    let filter = std::env::var("RUST_LOG").unwrap_or_else(|_| "info".to_string());
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .init();
}

fn compute_client_id() -> String {
    if let Ok(id) = std::env::var("LANMON_CLIENT_ID") {
        return id;
    }
    let hostname = hostname::get()
        .unwrap_or_default()
        .to_string_lossy()
        .into_owned();
    let username = std::env::var("USER")
        .or_else(|_| std::env::var("USERNAME"))
        .unwrap_or_else(|_| "unknown".to_string());
    format!("{hostname}-{username}")
}

fn load_plugins() -> Vec<PluginConfig> {
    use std::fs;
    use std::path::Path;

    let path = Path::new("client-config.toml");
    if !path.exists() {
        info!("No client-config.toml found, running without plugins");
        return Vec::new();
    }

    let content = match fs::read_to_string(path) {
        Ok(c) => c,
        Err(e) => {
            warn!("Failed to read {}: {e:?}", path.display());
            return Vec::new();
        }
    };

    #[derive(Deserialize)]
    struct Wrapper {
        plugins: Vec<PluginConfig>,
    }

    match toml::from_str::<Wrapper>(&content) {
        Ok(cfg) => {
            info!("Loaded {} plugin(s) from {}", cfg.plugins.len(), path.display());
            cfg.plugins
        }
        Err(e) => {
            warn!("Failed to parse {}: {e:?}", path.display());
            Vec::new()
        }
    }
}

async fn discover_server(mdns: &ServiceDaemon) -> anyhow::Result<ServerEndpoint> {
    use tokio::time;

    let receiver = mdns.browse(SERVICE_TYPE)?;
    let timeout = Duration::from_secs(15);

    let fut = async move {
        loop {
            let event = receiver.recv_async().await?;

            match event {
                ServiceEvent::ServiceResolved(info) => {
                    if !info.is_valid() {
                        continue;
                    }

                    let port = info.get_port();
                    let host = info.get_hostname().to_string();
                    let addrs_v4 = info.get_addresses_v4();
                    let ip = addrs_v4
                        .iter()
                        .next()
                        .map(|ip| ip.to_string())
                        .unwrap_or(host.clone());

                    let base_url = format!("http://{}:{}", ip, port);

                    tracing::info!(
                        "Discovered server {} ({})",
                        info.get_fullname(),
                        base_url
                    );

                    return Ok::<ServerEndpoint, anyhow::Error>(ServerEndpoint { base_url });
                }
                other => {
                    trace_if_enabled(&other);
                }
            }
        }
    };

    let res = time::timeout(timeout, fut)
        .await
        .context("mDNS discovery timeout")??;

    Ok(res)
}


fn trace_if_enabled(event: &ServiceEvent) {
    #[cfg(debug_assertions)]
    {
        tracing::debug!("mDNS event: {:?}", event);
    }
}

async fn run_plugins(configs: &[PluginConfig]) -> Vec<PluginResult> {
    let mut results = Vec::new();
    for cfg in configs {
        results.push(run_one_plugin(cfg).await);
    }
    results
}

async fn run_one_plugin(cfg: &PluginConfig) -> PluginResult {
    use tokio::process::Command;
    use tokio::time;

    let mut cmd = Command::new(&cfg.command);
    cmd.args(&cfg.args);

    let timeout = Duration::from_secs(cfg.timeout_secs);
    let mut status = PluginStatus::Ok;
    let mut stdout = String::new();
    let mut stderr = String::new();
    let mut parsed_json = None;

    match time::timeout(timeout, cmd.output()).await {
        Ok(Ok(output)) => {
            stdout = String::from_utf8_lossy(&output.stdout).to_string();
            stderr = String::from_utf8_lossy(&output.stderr).to_string();

            const MAX_LEN: usize = 16 * 1024;
            if stdout.len() > MAX_LEN {
                stdout.truncate(MAX_LEN);
            }
            if stderr.len() > MAX_LEN {
                stderr.truncate(MAX_LEN);
            }

            parsed_json = serde_json::from_str(&stdout).ok();
            if !output.status.success() {
                status = PluginStatus::Error;
            }
        }
        Ok(Err(e)) => {
            status = PluginStatus::Error;
            stderr = format!("Failed to spawn: {e}");
        }
        Err(_) => {
            status = PluginStatus::Timeout;
            stderr = format!("Timed out after {} seconds", cfg.timeout_secs);
        }
    }

    PluginResult {
        id: cfg.id.clone(),
        status,
        stdout,
        stderr,
        parsed_json,
    }
}

async fn register_client(
    http: &reqwest::Client,
    server: &ServerEndpoint,
    shared_token: &Option<String>,
    info: &ClientInfo,
) -> anyhow::Result<()> {
    let mut req = http
        .post(format!("{}/api/v1/register", server.base_url))
        .json(&RegisterRequest {
            client: info.clone(),
        });

    if let Some(token) = shared_token {
        req = req.header("x-auth-token", token);
    }

    let resp = req.send().await?;
    if !resp.status().is_success() {
        anyhow::bail!("register failed with status {}", resp.status());
    }
    Ok(())
}

async fn send_heartbeat(
    http: &reqwest::Client,
    server: &ServerEndpoint,
    shared_token: &Option<String>,
    hb: &HeartbeatRequest,
) -> anyhow::Result<()> {
    let mut req = http
        .post(format!("{}/api/v1/heartbeat", server.base_url))
        .json(hb);

    if let Some(token) = shared_token {
        req = req.header("x-auth-token", token);
    }

    let resp = req.send().await?;
    if !resp.status().is_success() {
        anyhow::bail!("heartbeat failed with status {}", resp.status());
    }
    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    init_tracing();

    let heartbeat_secs: u64 = std::env::var("LANMON_HEARTBEAT_SECS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(30);

    let plugins = load_plugins();
    let client_id = compute_client_id();
    let hostname_str = hostname::get()
        .unwrap_or_default()
        .to_string_lossy()
        .into_owned();
    let version = env!("CARGO_PKG_VERSION").to_string();

    let mut base_info = ClientInfo {
        id: client_id.clone(),
        hostname: hostname_str.clone(),
        ip: String::new(),
        version: version.clone(),
        labels: Default::default(),
    };
    base_info
        .labels
        .insert("os".into(), std::env::consts::OS.into());
    base_info
        .labels
        .insert("arch".into(), std::env::consts::ARCH.into());

    let mdns = ServiceDaemon::new()?;
    let http_client = reqwest::Client::new();
    let shared_token = std::env::var("LANMON_SHARED_TOKEN").ok();

    loop {
        info!("Searching for server via mDNS...");
        match discover_server(&mdns).await {
            Ok(server) => {
                info!("Using server at {}", server.base_url);

                if let Err(e) = register_client(&http_client, &server, &shared_token, &base_info).await {
                    warn!("Register failed: {e:?}");
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    continue;
                }

                loop {
                    let plugin_results = run_plugins(&plugins).await;
                    let hb = HeartbeatRequest {
                        client_id: client_id.clone(),
                        info: base_info.clone(),
                        plugins: plugin_results,
                        timestamp: Utc::now(),
                    };

                    if let Err(e) =
                        send_heartbeat(&http_client, &server, &shared_token, &hb).await
                    {
                        warn!("Heartbeat failed: {e:?}, will rediscover server");
                        break;
                    }

                    tokio::time::sleep(Duration::from_secs(heartbeat_secs)).await;
                }
            }
            Err(e) => {
                warn!("Discovery failed: {e:?}");
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
        }
    }
}
