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

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct EconomyView {
    #[serde(default)]
    pub population: u64,
    #[serde(default)]
    pub food: i64,
    #[serde(default)]
    pub wood: i64,
    #[serde(default)]
    pub level: u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct PrivateView {
    pub stockpile: i64,
    #[serde(default)]
    pub economy: Option<EconomyView>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Proposal {
    pub id: u64,
    pub from: u32,
    pub to: u32,
    pub amount: i64,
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
    fn command(
        id: String,
        action: &str,
        region: Option<u32>,
        to: Option<u32>,
        amount: Option<i64>,
        proposal_id: Option<u64>,
    ) -> Self {
        Self::Command {
            id: Some(id),
            action: action.to_string(),
            region,
            to,
            amount,
            proposal_id,
        }
    }

    pub fn claim(id: String, region: u32) -> Self {
        Self::command(id, "claim", Some(region), None, None, None)
    }

    pub fn propose_transfer(id: String, to: u32, amount: i64) -> Self {
        Self::command(id, "propose_transfer", None, Some(to), Some(amount), None)
    }

    pub fn accept_proposal(id: String, proposal_id: u64) -> Self {
        Self::command(id, "accept_proposal", None, None, None, Some(proposal_id))
    }

    /// The server accepts `reject_proposal` from either the proposer
    /// (withdrawal) or the recipient (rejection).
    pub fn reject_proposal(id: String, proposal_id: u64) -> Self {
        Self::command(id, "reject_proposal", None, None, None, Some(proposal_id))
    }

    pub fn upgrade(id: String) -> Self {
        Self::command(id, "upgrade", None, None, None, None)
    }
}
