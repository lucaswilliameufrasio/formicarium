//! Bevy resources and protocol-independent client state.

use bevy::prelude::Resource;
use serde_json::Value;

use crate::content::{explain_error, player_label, region_name};
use crate::protocol::{EconomyView, Proposal, RegionView, RoleView, ServerMessage};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClientRole {
    Player(u32),
    Spectator,
}

impl ClientRole {
    pub fn player(self) -> Option<u32> {
        match self {
            Self::Player(id) => Some(id),
            Self::Spectator => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Connection {
    Connecting,
    Live,
    Reconnecting,
}

#[derive(Clone, Debug)]
pub struct UiError {
    pub code: String,
    pub message: String,
    pub explanation: String,
    pub request_id: Option<String>,
}

impl UiError {
    pub fn new(code: String, message: String, request_id: Option<String>) -> Self {
        let explanation = explain_error(&code, &message);
        Self {
            code,
            message,
            explanation,
            request_id,
        }
    }
}

#[derive(Clone, Debug)]
pub struct PendingClaim {
    pub request_id: String,
    pub region: u32,
}

#[derive(Clone, Debug)]
pub enum PendingTransfer {
    Propose {
        request_id: String,
        to: u32,
        amount: i64,
    },
    Accept {
        request_id: String,
        proposal_id: u64,
    },
    Reject {
        request_id: String,
        proposal_id: u64,
    },
}

impl PendingTransfer {
    pub fn request_id(&self) -> &str {
        match self {
            Self::Propose { request_id, .. }
            | Self::Accept { request_id, .. }
            | Self::Reject { request_id, .. } => request_id,
        }
    }

    pub fn proposal_id(&self) -> Option<u64> {
        match self {
            Self::Accept { proposal_id, .. } | Self::Reject { proposal_id, .. } => {
                Some(*proposal_id)
            }
            Self::Propose { .. } => None,
        }
    }
}

#[derive(Clone, Debug)]
pub struct PendingUpgrade {
    pub request_id: String,
}

#[derive(Resource)]
pub struct ClientState {
    pub role: ClientRole,
    pub regions: Vec<RegionView>,
    pub proposals: Vec<Value>,
    pub stockpile: Option<i64>,
    pub economy: Option<EconomyView>,
    pub version: u64,
    pub selected: Option<u32>,
    pub connection: Connection,
    pub has_snapshot: bool,
    pub last_error: Option<UiError>,
    pub pending_claim: Option<PendingClaim>,
    pub pending_transfer: Option<PendingTransfer>,
    pub pending_upgrade: Option<PendingUpgrade>,
    pub last_event: Option<String>,
    pub request_counter: u64,
    pub dirty: bool,
    pub next_connect_at_ms: f64,
}

impl ClientState {
    pub fn new(role: ClientRole) -> Self {
        Self {
            role,
            regions: Vec::new(),
            proposals: Vec::new(),
            stockpile: None,
            economy: None,
            version: 0,
            selected: None,
            connection: Connection::Connecting,
            has_snapshot: false,
            last_error: None,
            pending_claim: None,
            pending_transfer: None,
            pending_upgrade: None,
            last_event: None,
            request_counter: 0,
            dirty: true,
            next_connect_at_ms: 0.0,
        }
    }

    pub fn player(&self) -> Option<u32> {
        self.role.player()
    }

    pub fn region(&self, id: u32) -> Option<&RegionView> {
        self.regions.iter().find(|region| region.id == id)
    }

    pub fn selected_region(&self) -> Option<&RegionView> {
        self.selected.and_then(|id| self.region(id))
    }

    pub fn legal_targets(&self) -> Vec<u32> {
        let Some(player) = self.player() else {
            return Vec::new();
        };
        let owned: Vec<u32> = self
            .regions
            .iter()
            .filter(|region| region.owner == Some(player))
            .map(|region| region.id)
            .collect();
        if owned.is_empty() {
            return self
                .regions
                .iter()
                .filter(|region| region.owner.is_none())
                .map(|region| region.id)
                .collect();
        }
        let mut targets: Vec<u32> = self
            .regions
            .iter()
            .filter(|region| {
                region.owner.is_none()
                    && region
                        .neighbors
                        .iter()
                        .any(|neighbor| owned.contains(neighbor))
            })
            .map(|region| region.id)
            .collect();
        targets.sort_unstable();
        targets
    }

    pub fn is_legal(&self, region_id: u32) -> bool {
        self.legal_targets().contains(&region_id)
    }

    pub fn owned_count(&self) -> usize {
        let Some(player) = self.player() else {
            return 0;
        };
        self.regions
            .iter()
            .filter(|region| region.owner == Some(player))
            .count()
    }

    pub fn proposal_items(&self) -> Vec<Proposal> {
        let mut items: Vec<Proposal> = self
            .proposals
            .iter()
            .filter_map(|value| {
                let id = value
                    .get("id")
                    .and_then(Value::as_u64)
                    .or_else(|| value.get("proposal_id").and_then(Value::as_u64))?;
                let from = value.get("from")?.as_u64()? as u32;
                let to = value.get("to")?.as_u64()? as u32;
                let amount = value.get("amount")?.as_i64()?;
                Some(Proposal {
                    id,
                    from,
                    to,
                    amount,
                })
            })
            .collect();
        items.sort_by_key(|proposal| proposal.id);
        items.dedup_by_key(|proposal| proposal.id);
        items
    }

    fn private_is_visible(&self) -> bool {
        self.player().is_some()
    }

    fn request_matches(request_id: &Option<String>, pending_id: &str) -> bool {
        match request_id {
            Some(id) => id == pending_id,
            None => true,
        }
    }

    fn remove_proposal(&mut self, proposal_id: u64) {
        self.proposals.retain(|proposal| {
            proposal.get("id").and_then(Value::as_u64) != Some(proposal_id)
                && proposal.get("proposal_id").and_then(Value::as_u64) != Some(proposal_id)
        });
    }

    pub fn apply_message(&mut self, message: ServerMessage) {
        match message {
            ServerMessage::Snapshot {
                version,
                role,
                regions,
                proposals,
                private,
                ..
            } => {
                let had_snapshot = self.has_snapshot;
                self.role = match role {
                    RoleView::Player { player } => ClientRole::Player(player),
                    RoleView::Spectator => ClientRole::Spectator,
                };
                self.regions = regions;
                self.proposals = proposals;
                let is_player = self.private_is_visible();
                self.stockpile = if is_player {
                    private.as_ref().map(|view| view.stockpile)
                } else {
                    None
                };
                self.economy = if is_player {
                    private.and_then(|view| view.economy)
                } else {
                    None
                };
                self.version = version;
                self.has_snapshot = true;
                self.connection = Connection::Live;
                self.next_connect_at_ms = 0.0;
                self.pending_claim = None;
                self.pending_transfer = None;
                self.pending_upgrade = None;
                self.last_error = None;
                if self
                    .selected
                    .is_none_or(|id| !self.regions.iter().any(|region| region.id == id))
                {
                    self.selected = self.default_selection();
                }
                self.last_event = Some(if had_snapshot {
                    format!("Reconectado · estado sincronizado na versão {version}.")
                } else {
                    format!("Mapa carregado · versão {version}.")
                });
                self.dirty = true;
            }
            ServerMessage::Update {
                version,
                event,
                private,
                ..
            } => {
                self.version = version;
                if self.private_is_visible() {
                    if let Some(private) = private {
                        self.stockpile = Some(private.stockpile);
                        if let Some(economy) = private.economy {
                            self.economy = Some(economy);
                        }
                    }
                } else {
                    // Spectators never keep or display private values, even if
                    // a malformed or stale message carried them.
                    self.stockpile = None;
                    self.economy = None;
                }
                let kind = event.get("kind").and_then(Value::as_str).unwrap_or("");
                match kind {
                    "tick" => {
                        let tick = event.get("tick").and_then(Value::as_u64);
                        self.last_event = Some(match tick {
                            Some(tick) => {
                                format!("Tick {tick} · recursos sincronizados pelo servidor.")
                            }
                            None => "Tick do mundo · recursos sincronizados.".to_string(),
                        });
                    }
                    "upgrade" => {
                        let actor = event
                            .get("player")
                            .and_then(Value::as_u64)
                            .map(|id| id as u32);
                        let level = event.get("level").and_then(Value::as_u64);
                        let own = self.player();
                        if actor.is_some() && actor == own {
                            self.pending_upgrade = None;
                        }
                        self.last_event = Some(match (actor, level) {
                            (Some(actor), Some(level)) if Some(actor) == own => {
                                format!("Reino evoluído para o nível {level}.")
                            }
                            (Some(actor), Some(level)) => {
                                format!("{} evoluiu para o nível {level}.", player_label(actor))
                            }
                            (Some(actor), None) => {
                                format!("{} concluiu uma melhoria.", player_label(actor))
                            }
                            _ => "Melhoria de reino atualizada pelo servidor.".to_string(),
                        });
                    }
                    "claim" => {
                        let region_id = event.get("region").and_then(Value::as_u64);
                        let owner = event.get("owner").and_then(Value::as_u64);
                        let player = event.get("player").and_then(Value::as_u64);
                        if let (Some(region_id), Some(owner)) = (region_id, owner) {
                            let region_id = region_id as u32;
                            let owner = owner as u32;
                            if let Some(region) = self
                                .regions
                                .iter_mut()
                                .find(|region| region.id == region_id)
                            {
                                region.owner = Some(owner);
                            }
                            let name = region_name(region_id);
                            if let Some(pending) = &self.pending_claim
                                && pending.region == region_id
                                && Some(owner) == self.player()
                            {
                                self.pending_claim = None;
                                self.last_error = None;
                                self.last_event =
                                    Some(format!("Expansão confirmada: {name} agora é teu."));
                            } else if Some(owner) == self.player() {
                                self.last_event = Some(format!("{name} passou para o teu reino."));
                            } else if let Some(actor) = player {
                                self.last_event = Some(format!(
                                    "{} expandiu para {name}.",
                                    crate::content::owner_short(Some(actor as u32))
                                ));
                            }
                        }
                    }
                    "proposal_created" => {
                        let id = event
                            .get("proposal_id")
                            .and_then(Value::as_u64)
                            .or_else(|| event.get("id").and_then(Value::as_u64));
                        let from = event
                            .get("from")
                            .and_then(Value::as_u64)
                            .map(|value| value as u32);
                        let to = event
                            .get("to")
                            .and_then(Value::as_u64)
                            .map(|value| value as u32);
                        let amount = event.get("amount").and_then(Value::as_i64);
                        let duplicate = id.is_some_and(|id| {
                            self.proposals.iter().any(|proposal| {
                                proposal.get("id").and_then(Value::as_u64) == Some(id)
                                    || proposal.get("proposal_id").and_then(Value::as_u64)
                                        == Some(id)
                            })
                        });
                        if !duplicate {
                            self.proposals.push(event.clone());
                        }
                        let own = self.player();
                        let clears_pending = matches!(
                            &self.pending_transfer,
                            Some(PendingTransfer::Propose { to: pending_to, amount: pending_amount, .. })
                                if from == own
                                    && to == Some(*pending_to)
                                    && amount == Some(*pending_amount)
                        );
                        if clears_pending {
                            self.pending_transfer = None;
                        }
                        self.last_event = Some(if to == own {
                            format!(
                                "Proposta de transferência recebida de {}.",
                                player_label(from.unwrap_or(0))
                            )
                        } else if from == own {
                            format!(
                                "Proposta de transferência enviada para {}.",
                                player_label(to.unwrap_or(0))
                            )
                        } else {
                            "Nova proposta de transferência pública.".to_string()
                        });
                    }
                    "transfer" => {
                        let id = event.get("proposal_id").and_then(Value::as_u64);
                        if let Some(id) = id {
                            self.remove_proposal(id);
                            if self
                                .pending_transfer
                                .as_ref()
                                .and_then(PendingTransfer::proposal_id)
                                == Some(id)
                            {
                                self.pending_transfer = None;
                            }
                        }
                        let from = event
                            .get("from")
                            .and_then(Value::as_u64)
                            .map(|value| value as u32);
                        let to = event
                            .get("to")
                            .and_then(Value::as_u64)
                            .map(|value| value as u32);
                        let amount = event.get("amount").and_then(Value::as_i64).unwrap_or(0);
                        self.last_event = Some(if Some(to.unwrap_or(0)) == self.player() {
                            format!(
                                "Transferência recebida: {amount} de {}.",
                                player_label(from.unwrap_or(0))
                            )
                        } else if Some(from.unwrap_or(0)) == self.player() {
                            format!(
                                "Transferência concluída para {}.",
                                player_label(to.unwrap_or(0))
                            )
                        } else {
                            "Transferência de recursos concluída.".to_string()
                        });
                    }
                    "proposal_rejected" => {
                        let id = event.get("proposal_id").and_then(Value::as_u64);
                        let withdrawn = id.is_some_and(|id| {
                            self.pending_transfer.as_ref().is_some_and(|pending| {
                                matches!(pending, PendingTransfer::Reject { proposal_id, .. } if *proposal_id == id)
                            })
                        });
                        if let Some(id) = id {
                            self.remove_proposal(id);
                            if self
                                .pending_transfer
                                .as_ref()
                                .and_then(PendingTransfer::proposal_id)
                                == Some(id)
                            {
                                self.pending_transfer = None;
                            }
                        }
                        let from = event
                            .get("from")
                            .and_then(Value::as_u64)
                            .map(|value| value as u32);
                        let own = self.player();
                        self.last_event = Some(if withdrawn || (from.is_some() && from == own) {
                            "Proposta retirada.".to_string()
                        } else {
                            "Proposta recusada.".to_string()
                        });
                    }
                    _ => {
                        self.last_event = Some("Estado atualizado pelo servidor.".to_string());
                    }
                }
                self.dirty = true;
            }
            ServerMessage::Error {
                request_id,
                code,
                message,
                ..
            } => {
                if let Some(pending) = &self.pending_claim
                    && Self::request_matches(&request_id, &pending.request_id)
                {
                    self.pending_claim = None;
                }
                if let Some(pending) = &self.pending_transfer
                    && Self::request_matches(&request_id, pending.request_id())
                {
                    self.pending_transfer = None;
                }
                if let Some(pending) = &self.pending_upgrade
                    && Self::request_matches(&request_id, &pending.request_id)
                {
                    self.pending_upgrade = None;
                }
                self.last_error = Some(UiError::new(code, message, request_id));
                self.last_event = Some("Comando recusado pelo servidor.".to_string());
                self.dirty = true;
            }
        }
    }

    pub fn default_selection(&self) -> Option<u32> {
        let player = self.player();
        if let Some(player) = player
            && let Some(region) = self
                .regions
                .iter()
                .find(|region| region.owner == Some(player))
        {
            return Some(region.id);
        }
        self.regions.first().map(|region| region.id)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol::ClientMessage;
    use serde_json::json;

    fn snapshot(version: u64, owner0: Option<u32>, stockpile: i64) -> ServerMessage {
        serde_json::from_value(json!({
            "type": "snapshot",
            "protocol": 1,
            "version": version,
            "role": {"kind": "player", "player": 1},
            "regions": [
                {"id": 0, "owner": owner0, "neighbors": [1, 2], "resource": 300},
                {"id": 1, "owner": null, "neighbors": [0, 3], "resource": 200},
                {"id": 2, "owner": null, "neighbors": [0, 3], "resource": 250},
                {"id": 3, "owner": null, "neighbors": [1, 2], "resource": 400}
            ],
            "proposals": [],
            "private": {"stockpile": stockpile},
            "outbound_queue": 8
        }))
        .unwrap()
    }

    fn claim_event(
        version: u64,
        player: u32,
        region: u32,
        owner: u32,
        stockpile: Option<i64>,
    ) -> ServerMessage {
        serde_json::from_value(json!({
            "type": "update",
            "protocol": 1,
            "version": version,
            "event": {"kind": "claim", "player": player, "region": region, "owner": owner},
            "private": stockpile.map(|value| json!({"stockpile": value}))
        }))
        .unwrap()
    }

    #[test]
    fn first_snapshot_makes_every_neutral_region_legal() {
        let mut state = ClientState::new(ClientRole::Player(1));
        state.apply_message(snapshot(0, None, 5000));
        assert_eq!(state.role, ClientRole::Player(1));
        assert_eq!(state.connection, Connection::Live);
        assert_eq!(state.version, 0);
        assert_eq!(state.stockpile, Some(5000));
        assert_eq!(state.selected, Some(0));
        assert_eq!(state.owned_count(), 0);
        assert_eq!(state.legal_targets(), vec![0, 1, 2, 3]);
        assert_eq!(
            state.last_event.as_deref(),
            Some("Mapa carregado · versão 0.")
        );
    }

    #[test]
    fn accepted_claim_updates_ownership_stockpile_and_frontier() {
        let mut state = ClientState::new(ClientRole::Player(1));
        state.apply_message(snapshot(0, Some(1), 5000));
        assert_eq!(state.legal_targets(), vec![1, 2]);
        state.selected = Some(1);
        state.pending_claim = Some(PendingClaim {
            request_id: "claim-1".to_string(),
            region: 1,
        });
        state.apply_message(claim_event(1, 1, 1, 1, Some(4800)));
        assert!(state.pending_claim.is_none());
        assert!(state.last_error.is_none());
        assert_eq!(state.region(1).unwrap().owner, Some(1));
        assert_eq!(state.stockpile, Some(4800));
        assert_eq!(state.version, 1);
        assert_eq!(state.legal_targets(), vec![2, 3]);
        assert_eq!(
            state.last_event.as_deref(),
            Some("Expansão confirmada: Bosque Alto agora é teu.")
        );
    }

    #[test]
    fn other_player_claim_removes_region_from_legal_frontier() {
        let mut state = ClientState::new(ClientRole::Player(1));
        state.apply_message(snapshot(0, Some(1), 5000));
        state.apply_message(claim_event(1, 2, 2, 2, None));
        assert_eq!(state.region(2).unwrap().owner, Some(2));
        assert_eq!(state.legal_targets(), vec![1]);
        assert_eq!(state.stockpile, Some(5000));
        assert_eq!(
            state.last_event.as_deref(),
            Some("Sul expandiu para Colina do Sol.")
        );
    }

    #[test]
    fn rejected_command_clears_pending_claim_and_explains_conflict() {
        let mut state = ClientState::new(ClientRole::Player(1));
        state.apply_message(snapshot(0, Some(1), 5000));
        state.pending_claim = Some(PendingClaim {
            request_id: "claim-7".to_string(),
            region: 1,
        });
        let error: ServerMessage = serde_json::from_value(json!({
            "type": "error",
            "protocol": 1,
            "request_id": "claim-7",
            "code": "conflict",
            "message": "region 1 is already owned by player 2"
        }))
        .unwrap();
        state.apply_message(error);
        assert!(state.pending_claim.is_none());
        assert_eq!(state.version, 0);
        assert_eq!(state.stockpile, Some(5000));
        let ui_error = state.last_error.as_ref().unwrap();
        assert_eq!(ui_error.code, "conflict");
        assert_eq!(ui_error.request_id.as_deref(), Some("claim-7"));
        assert!(ui_error.explanation.contains("ocupada por outro reino"));
        assert_eq!(
            state.last_event.as_deref(),
            Some("Comando recusado pelo servidor.")
        );
    }

    #[test]
    fn reconnect_snapshot_replaces_local_state_and_preserves_selection() {
        let mut state = ClientState::new(ClientRole::Player(1));
        state.apply_message(snapshot(0, None, 5000));
        state.selected = Some(2);
        state.connection = Connection::Reconnecting;
        state.pending_claim = Some(PendingClaim {
            request_id: "claim-1".to_string(),
            region: 2,
        });
        state.apply_message(snapshot(5, Some(2), 5000));
        assert_eq!(state.connection, Connection::Live);
        assert_eq!(state.version, 5);
        assert_eq!(state.selected, Some(2));
        assert_eq!(state.region(0).unwrap().owner, Some(2));
        assert!(state.pending_claim.is_none());
        assert!(state.last_error.is_none());
        assert_eq!(
            state.last_event.as_deref(),
            Some("Reconectado · estado sincronizado na versão 5.")
        );
    }

    #[test]
    fn spectator_has_no_stockpile_or_legal_targets() {
        let mut state = ClientState::new(ClientRole::Spectator);
        let message: ServerMessage = serde_json::from_value(json!({
            "type": "snapshot",
            "protocol": 1,
            "version": 3,
            "role": {"kind": "spectator"},
            "regions": [
                {"id": 0, "owner": 1, "neighbors": [1], "resource": 300},
                {"id": 1, "owner": null, "neighbors": [0], "resource": 200}
            ],
            "proposals": [],
            "private": null,
            "outbound_queue": 8
        }))
        .unwrap();
        state.apply_message(message);
        assert_eq!(state.role, ClientRole::Spectator);
        assert_eq!(state.stockpile, None);
        assert_eq!(state.owned_count(), 0);
        assert!(state.legal_targets().is_empty());
        assert_eq!(state.selected, Some(0));
    }

    #[test]
    fn claim_command_serializes_the_server_wire_shape() {
        let message = ClientMessage::claim("claim-1".to_string(), 4);
        let value = serde_json::to_value(&message).unwrap();
        assert_eq!(
            value,
            json!({"type": "command", "id": "claim-1", "action": "claim", "region": 4})
        );
    }
}
