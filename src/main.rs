use std::{
    net::SocketAddr,
    sync::Arc,
    time::Duration,
};

use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    response::Html,
    routing::{get, post},
    Json, Router,
};
use chrono::{DateTime, Utc};
use dashmap::DashMap;
use lanmon_common::{
    ClientId, ClientInfo, ClientSnapshot, HeartbeatRequest, HeartbeatResponse, PluginResult,
    RegisterRequest, RegisterResponse,
};
use mdns_sd::{ServiceDaemon, ServiceInfo};
use tracing::{error, info, warn};

const SERVICE_TYPE: &str = "_lanmon._tcp.local.";
const SERVER_PORT: u16 = 8800;

#[derive(Clone)]
struct AppState {
    clients: Arc<DashMap<ClientId, ClientEntry>>,
    shared_token: Option<String>,
}

#[derive(Clone)]
struct ClientEntry {
    info: ClientInfo,
    last_seen: DateTime<Utc>,
    last_plugins: Vec<PluginResult>,
}

impl AppState {
    fn new(shared_token: Option<String>) -> Self {
        Self {
            clients: Arc::new(DashMap::new()),
            shared_token,
        }
    }

    fn update_from_register(&self, req: RegisterRequest) {
        let now = Utc::now();
        let entry = ClientEntry {
            info: req.client.clone(),
            last_seen: now,
            last_plugins: Vec::new(),
        };
        self.clients.insert(req.client.id.clone(), entry);
    }

    fn update_from_heartbeat(&self, hb: HeartbeatRequest) {
        let entry = ClientEntry {
            info: hb.info.clone(),
            last_seen: hb.timestamp,
            last_plugins: hb.plugins.clone(),
        };
        self.clients.insert(hb.client_id, entry);
    }

    fn list_clients(&self) -> Vec<ClientSnapshot> {
        self.clients
            .iter()
            .map(|entry| ClientSnapshot {
                info: entry.value().info.clone(),
                last_seen: entry.value().last_seen,
                last_plugins: entry.value().last_plugins.clone(),
            })
            .collect()
    }
}

fn init_tracing() {
    let filter = std::env::var("RUST_LOG").unwrap_or_else(|_| "info".to_string());
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .init();
}

fn html_escape(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            _ => out.push(ch),
        }
    }
    out
}

fn spawn_reaper(state: AppState) {
    let ttl_secs: i64 = std::env::var("LANMON_CLIENT_TTL_SECS")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(300); 

    tokio::spawn(async move {
        let ttl = chrono::Duration::seconds(ttl_secs.max(10)); 
        loop {
            let now = Utc::now();
            let mut to_remove = Vec::new();

            for entry in state.clients.iter() {
                let last_seen = entry.value().last_seen;
                if now - last_seen > ttl {
                    to_remove.push(entry.key().clone());
                }
            }

            for key in to_remove {
                state.clients.remove(&key);
                info!("Removed stale client {}", key);
            }

            tokio::time::sleep(Duration::from_secs(30)).await;
        }
    });
}

fn register_mdns(mdns: &ServiceDaemon, port: u16) -> anyhow::Result<()> {
    let hostname = hostname::get()
        .unwrap_or_default()
        .to_string_lossy()
        .into_owned();

    let host_name = format!("{hostname}.local.");
    let instance_name = format!("lanmon-{hostname}");
    let properties = [("path", "/")];

    let service_info = ServiceInfo::new(
        SERVICE_TYPE,
        &instance_name,
        &host_name,
        "0.0.0.0",
        port,
        &properties,
    )?
    .enable_addr_auto();

    mdns.register(service_info)?;
    info!("Registered mDNS service {SERVICE_TYPE} on port {port}");
    Ok(())
}

fn ensure_auth(headers: &HeaderMap, expected: &Option<String>) -> Result<(), StatusCode> {
    if let Some(expected) = expected {
        let Some(provided) = headers.get("x-auth-token").and_then(|v| v.to_str().ok()) else {
            return Err(StatusCode::UNAUTHORIZED);
        };
        if provided != expected {
            return Err(StatusCode::UNAUTHORIZED);
        }
    }
    Ok(())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    init_tracing();

    let shared_token = std::env::var("LANMON_SHARED_TOKEN").ok();
    let state = AppState::new(shared_token);
    spawn_reaper(state.clone());

    let mdns = ServiceDaemon::new()?;
    register_mdns(&mdns, SERVER_PORT)?;

    let app = Router::new()
        .route("/", get(index))
        .route("/api/v1/clients", get(list_clients))
        .route("/api/v1/register", post(register))
        .route("/api/v1/heartbeat", post(heartbeat))
        .with_state(state.clone());

    let addr = SocketAddr::from(([0, 0, 0, 0], SERVER_PORT));
    info!("Listening on http://{addr}");

    if let Err(e) = axum::Server::bind(&addr)
        .serve(app.into_make_service())
        .await
    {
        error!("Server error: {e:?}");
    }

    if let Err(e) = mdns.shutdown() {
        warn!("Failed to shutdown mDNS daemon: {e:?}");
    }

    Ok(())
}

async fn index(State(state): State<AppState>) -> Html<String> {
    let clients = state.list_clients();

    let mut html = String::new();
    html.push_str("<!doctype html><html lang='en'><head><meta charset='utf-8'>");
    html.push_str("<title>LAN Monitor</title>");
    html.push_str(
        "<style>
body { font-family: system-ui, -apple-system, BlinkMacSystemFont, sans-serif; margin: 16px; }
table { border-collapse: collapse; width: 100%; }
th, td { border: 1px solid #ccc; padding: 4px 8px; vertical-align: top; }
th { background: #f0f0f0; }
pre { margin: 0; font-size: 0.8em; max-height: 8em; overflow: auto; }
.badge { display: inline-block; padding: 2px 6px; border-radius: 4px; background: #eee; margin-right: 4px; }
.status-ok { color: #0a0; }
.status-error { color: #a00; }
.status-timeout { color: #a60; }
        </style>",
    );
    html.push_str("</head><body>");
    html.push_str("<h1>LAN Clients</h1>");

    html.push_str("<table><thead><tr>");
    html.push_str("<th>Client ID</th><th>Host</th><th>Last Seen (UTC)</th>");
    html.push_str("<th>Labels</th><th>Plugins</th>");
    html.push_str("</tr></thead><tbody>");

    for c in clients {
        html.push_str("<tr>");

        html.push_str(&format!(
            "<td>{}</td>",
            html_escape(&c.info.id)
        ));
        html.push_str(&format!(
            "<td>{}<br><small>ip={}</small></td>",
            html_escape(&c.info.hostname),
            html_escape(&c.info.ip),
        ));
        html.push_str(&format!(
            "<td>{}</td>",
            html_escape(&c.last_seen.to_rfc3339())
        ));

        // labels
        let mut labels_html = String::new();
        for (k, v) in &c.info.labels {
            labels_html.push_str(&format!(
                "<span class='badge'>{}={}</span>",
                html_escape(k),
                html_escape(v),
            ));
        }
        html.push_str(&format!("<td>{}</td>", labels_html));

        // plugins
        let mut plugins_html = String::new();
        for p in &c.last_plugins {
            let status_class = match p.status {
                lanmon_common::PluginStatus::Ok => "status-ok",
                lanmon_common::PluginStatus::Error => "status-error",
                lanmon_common::PluginStatus::Timeout => "status-timeout",
            };
            plugins_html.push_str(&format!(
                "<div><strong>{}</strong> <span class='{}'>[{:#?}]</span>",
                html_escape(&p.id),
                status_class,
                p.status
            ));

            if let Some(json) = &p.parsed_json {
                plugins_html.push_str("<br><pre>");
                plugins_html.push_str(&html_escape(&json.to_string()));
                plugins_html.push_str("</pre>");
            } else if !p.stdout.is_empty() {
                plugins_html.push_str("<br><pre>");
                plugins_html.push_str(&html_escape(&p.stdout));
                plugins_html.push_str("</pre>");
            }
            plugins_html.push_str("</div>");
        }
        html.push_str(&format!("<td>{}</td>", plugins_html));

        html.push_str("</tr>");
    }

    html.push_str("</tbody></table>");
    html.push_str("</body></html>");

    Html(html)
}

async fn list_clients(State(state): State<AppState>) -> Json<Vec<ClientSnapshot>> {
    Json(state.list_clients())
}

async fn register(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<RegisterRequest>,
) -> Result<Json<RegisterResponse>, StatusCode> {
    ensure_auth(&headers, &state.shared_token)?;
    state.update_from_register(req);
    Ok(Json(RegisterResponse { accepted: true }))
}

async fn heartbeat(
    State(state): State<AppState>,
    headers: HeaderMap,
    Json(req): Json<HeartbeatRequest>,
) -> Result<Json<HeartbeatResponse>, StatusCode> {
    ensure_auth(&headers, &state.shared_token)?;
    state.update_from_heartbeat(req);
    Ok(Json(HeartbeatResponse { accepted: true }))
}
