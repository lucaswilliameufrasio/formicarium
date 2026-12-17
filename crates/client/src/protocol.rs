//! Wire protocol shared with the authoritative `server` crate.

use serde::{Deserialize, Serialize};
use serde_json::Value;

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerMessage {
    Snapshot {
        version: u64,
        role: RoleView,
        regions: Vec<RegionView>,
        #[serde(default)]
        proposals: Vec<Value>,
        private: Option<PrivateView>,
    },
    Update {
        version: u64,
        event: Value,
        private: Option<PrivateView>,
    },
    Error {
        #[serde(default)]
        request_id: Option<String>,
        code: String,
        message: String,
    },
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RoleView {
    Player { player: u32 },
    Spectator,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct RegionView {
    pub id: u32,
    pub owner: Option<u32>,
    pub neighbors: Vec<u32>,
    pub resource: u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PrivateView {
    pub stockpile: i64,
}

#[derive(Debug, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientMessage {
    Command {
        id: Option<String>,
        action: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        region: Option<u32>,
        #[serde(skip_serializing_if = "Option::is_none")]
        to: Option<u32>,
        #[serde(skip_serializing_if = "Option::is_none")]
        amount: Option<i64>,
        #[serde(skip_serializing_if = "Option::is_none")]
        proposal_id: Option<u64>,
    },
}

impl ClientMessage {
    pub fn claim(id: String, region: u32) -> Self {
        Self::Command {
            id: Some(id),
            action: "claim".to_string(),
            region: Some(region),
            to: None,
            amount: None,
            proposal_id: None,
        }
    }
}
