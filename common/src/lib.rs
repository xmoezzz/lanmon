use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

pub type ClientId = String;

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct ClientInfo {
    pub id: ClientId,
    pub hostname: String,
    pub ip: String,
    pub version: String,
    #[serde(default)]
    pub labels: HashMap<String, String>,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
#[serde(rename_all = "snake_case")]
pub enum PluginStatus {
    Ok,
    Error,
    Timeout,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct PluginResult {
    pub id: String,
    pub status: PluginStatus,
    pub stdout: String,
    pub stderr: String,
    #[serde(default)]
    pub parsed_json: Option<serde_json::Value>,
}


#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct RegisterRequest {
    pub client: ClientInfo,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct RegisterResponse {
    pub accepted: bool,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct HeartbeatRequest {
    pub client_id: ClientId,
    pub info: ClientInfo,
    pub plugins: Vec<PluginResult>,
    pub timestamp: DateTime<Utc>,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct HeartbeatResponse {
    pub accepted: bool,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct ClientSnapshot {
    pub info: ClientInfo,
    pub last_seen: DateTime<Utc>,
    pub last_plugins: Vec<PluginResult>,
}
