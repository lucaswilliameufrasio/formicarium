//! Authoritative multiplayer session for Formicarium.
//!
//! A single actor owns the territory world, serializes claims and keeps a
//! bounded outbound queue per connected client. Clients are either players
//! (allowed to claim, with a private stockpile) or spectators (read-only).

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use futures_util::{SinkExt, StreamExt};
use serde::{Deserialize, Serialize};
use territory::{ClaimError, World};
use tokio::net::TcpListener;
use tokio::sync::{mpsc, oneshot};

mod lobby;
mod store;
pub use lobby::{Shutdown, application, durable_application};
use store::Store;

pub const PROTOCOL_VERSION: u8 = 1;
const COMMAND_QUEUE_CAPACITY: usize = 1024;
const MAX_REQUEST_ID_CHARS: usize = 64;
const WRITER_SEND_TIMEOUT: Duration = Duration::from_secs(2);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlayerConfig {
    pub id: u32,
    pub stockpile: i64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionConfig {
    pub width: u32,
    pub height: u32,
    pub seed: u64,
    pub regions: usize,
    pub players: Vec<PlayerConfig>,
    pub bots: Vec<PlayerConfig>,
    pub bot_interval_ms: Option<u64>,
    pub outbound_queue: usize,
    pub tick_interval_ms: Option<u64>,
}

impl Default for SessionConfig {
    fn default() -> Self {
        Self {
            width: 8,
            height: 8,
            seed: 2026,
            regions: 16,
            players: vec![
                PlayerConfig {
                    id: 1,
                    stockpile: 5000,
                },
                PlayerConfig {
                    id: 2,
                    stockpile: 4500,
                },
            ],
            bots: Vec::new(),
            bot_interval_ms: None,
            outbound_queue: 8,
            tick_interval_ms: None,
        }
    }
}

impl SessionConfig {
    fn validate(&self) -> Result<(), String> {
        if self.players.is_empty() && self.bots.is_empty() {
            return Err("at least one player or bot is required".to_string());
        }
        if self.outbound_queue == 0 {
            return Err("outbound_queue must be at least 1".to_string());
        }
        if self.tick_interval_ms == Some(0) || self.bot_interval_ms == Some(0) {
            return Err("bot_interval_ms must be positive".to_string());
        }
        let mut seen = std::collections::HashSet::new();
        for player in self.players.iter().chain(self.bots.iter()) {
            if player.id == 0 {
                return Err("player id must be positive".to_string());
            }
            if player.stockpile < 0 {
                return Err("player stockpile must not be negative".to_string());
            }
            if !seen.insert(player.id) {
                return Err(format!("duplicate player id {}", player.id));
            }
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClientRole {
    Player(u32),
    Spectator,
}

impl ClientRole {
    fn view(self) -> RoleView {
        match self {
            Self::Player(player) => RoleView::Player { player },
            Self::Spectator => RoleView::Spectator,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum RoleView {
    Player { player: u32 },
    Spectator,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct RegionView {
    pub id: u32,
    pub owner: Option<u32>,
    pub neighbors: Vec<u32>,
    pub resource: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct EconomyView {
    pub population: u64,
    pub food: i64,
    pub wood: i64,
    pub level: u64,
}
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct PrivateView {
    pub economy: EconomyView,
    pub stockpile: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ProposalView {
    pub id: u64,
    pub from: u32,
    pub to: u32,
    pub amount: i64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Event {
    Tick {
        tick: u64,
    },
    Upgrade {
        player: u32,
        level: u64,
    },
    Claim {
        player: u32,
        region: u32,
        owner: u32,
    },
    ProposalCreated {
        proposal_id: u64,
        from: u32,
        to: u32,
        amount: i64,
    },
    Transfer {
        proposal_id: u64,
        from: u32,
        to: u32,
        amount: i64,
    },
    ProposalRejected {
        proposal_id: u64,
        from: u32,
        to: u32,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ServerMessage {
    Snapshot {
        protocol: u8,
        version: u64,
        role: RoleView,
        regions: Vec<RegionView>,
        proposals: Vec<ProposalView>,
        private: Option<PrivateView>,
        outbound_queue: usize,
    },
    Update {
        protocol: u8,
        version: u64,
        event: Event,
        private: Option<PrivateView>,
    },
    Error {
        protocol: u8,
        request_id: Option<String>,
        code: String,
        message: String,
    },
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientMessage {
    Command {
        #[serde(default)]
        id: Option<String>,
        action: String,
        #[serde(default)]
        region: Option<u32>,
        #[serde(default)]
        to: Option<u32>,
        #[serde(default)]
        amount: Option<i64>,
        #[serde(default)]
        proposal_id: Option<u64>,
    },
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct SessionStats {
    pub version: u64,
    pub clients: usize,
    pub slow_evictions: u64,
    pub checksum: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct SessionAudit {
    pub tick: u64,
    pub economy: BTreeMap<u32, EconomyView>,
    pub next_proposal_id: u64,
    pub version: u64,
    pub owners: Vec<Option<u32>>,
    pub stockpiles: BTreeMap<u32, i64>,
    pub proposals: Vec<ProposalView>,
    pub slow_evictions: u64,
    pub checksum: u64,
}

#[derive(Clone)]
pub struct SessionHandle {
    commands: mpsc::Sender<SessionCommand>,
}

enum SessionCommand {
    Register {
        client_id: u64,
        role: ClientRole,
        outbound: mpsc::Sender<ServerMessage>,
        reply: oneshot::Sender<Result<(), String>>,
    },
    Client {
        client_id: u64,
        message: ClientMessage,
    },
    ProtocolError {
        client_id: u64,
        code: String,
        message: String,
    },
    Disconnect {
        client_id: u64,
    },
    Stats {
        reply: oneshot::Sender<SessionStats>,
    },
    Economy(Option<oneshot::Sender<()>>),
    BotTick {
        reply: Option<oneshot::Sender<()>>,
    },
    Audit {
        reply: oneshot::Sender<SessionAudit>,
    },
    Checkpoint {
        reply: oneshot::Sender<Result<(), String>>,
    },
}

struct Client {
    role: ClientRole,
    outbound: mpsc::Sender<ServerMessage>,
}

#[derive(Clone, Debug)]
struct Proposal {
    id: u64,
    from: u32,
    to: u32,
    amount: i64,
}

impl Proposal {
    fn view(&self) -> ProposalView {
        ProposalView {
            id: self.id,
            from: self.from,
            to: self.to,
            amount: self.amount,
        }
    }
}

type CommandError = (String, String);

/// An accepted event waiting for its batch to commit. Private views are taken
/// when the event is applied, so each update shows the state after that event
/// even when later events in the same batch change it again.
struct PendingEvent {
    event: Event,
    affected: Vec<u32>,
    private: Vec<(u32, PrivateView)>,
}

/// Group-commit bounds for one room actor.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Batching {
    /// Close the batch once it holds at least this many events.
    pub max_events: usize,
    /// Extra time to wait for more commands after the queue is drained.
    pub max_wait: Duration,
}

impl Default for Batching {
    fn default() -> Self {
        Self {
            max_events: 64,
            max_wait: Duration::ZERO,
        }
    }
}

struct SessionState {
    economy: settlement::State,
    realms: BTreeMap<u32, usize>,
    levels: Vec<u64>,
    pending: Vec<PendingEvent>,
    /// Errors evaluated against uncommitted events, released with their batch.
    deferred: Vec<(u64, ServerMessage)>,
    metrics: Arc<lobby::Metrics>,
    config: SessionConfig,
    world: World,
    stockpiles: HashMap<u32, i64>,
    bot_ids: Vec<u32>,
    version: u64,
    clients: HashMap<u64, Client>,
    pending_proposals: BTreeMap<u64, Proposal>,
    next_proposal_id: u64,
    slow_evictions: u64,
    /// Version of the latest durable checkpoint (0 for a new room).
    checkpoint_version: u64,
}

impl SessionState {
    fn new(config: SessionConfig) -> Result<Self, String> {
        config.validate()?;
        let world = World::new(config.width, config.height, config.seed, config.regions)
            .map_err(|error| format!("world creation failed: {error}"))?;
        let stockpiles = config
            .players
            .iter()
            .chain(config.bots.iter())
            .map(|player| (player.id, player.stockpile))
            .collect();
        let mut bot_ids: Vec<u32> = config.bots.iter().map(|bot| bot.id).collect();
        bot_ids.sort_unstable();
        let realms: BTreeMap<_, _> = config
            .players
            .iter()
            .chain(&config.bots)
            .enumerate()
            .map(|(i, p)| (p.id, i))
            .collect();
        let economy = settlement::State::new(settlement::Config {
            seed: config.seed,
            settlement_count: realms.len() as u32,
            ..Default::default()
        })
        .map_err(|e| e.to_string())?;
        Ok(Self {
            levels: vec![0; realms.len()],
            realms,
            economy,
            pending: vec![],
            deferred: vec![],
            metrics: Default::default(),
            config,
            world,
            stockpiles,
            bot_ids,
            version: 0,
            clients: HashMap::new(),
            pending_proposals: BTreeMap::new(),
            next_proposal_id: 1,
            slow_evictions: 0,
            checkpoint_version: 0,
        })
    }

    fn regions(&self) -> Vec<RegionView> {
        (0..self.world.region_count() as u32)
            .map(|id| RegionView {
                id,
                owner: self.world.owners()[id as usize],
                neighbors: self
                    .world
                    .region_neighbours(id)
                    .map(|neighbors| neighbors.to_vec())
                    .unwrap_or_default(),
                resource: self.world.resources()[id as usize],
            })
            .collect()
    }

    fn proposals_view(&self) -> Vec<ProposalView> {
        self.pending_proposals
            .values()
            .map(Proposal::view)
            .collect()
    }

    fn view(&self, player: u32) -> EconomyView {
        let i = self.realms[&player];
        let s = &self.economy.settlements[i];
        EconomyView {
            population: s.population,
            food: s.stocks[0],
            wood: s.stocks[1],
            level: self.levels[i],
        }
    }
    fn upgrade(&mut self, player: u32) -> Result<Event, CommandError> {
        let i = self.realms[&player];
        self.economy
            .apply_flows(
                self.economy.tick,
                &[settlement::Flow {
                    settlement: i as u32,
                    resource: settlement::Resource::Wood,
                    kind: settlement::LedgerKind::Consumption,
                    delta: -10,
                }],
            )
            .map_err(|_| {
                (
                    "insufficient_resources".into(),
                    "upgrade costs 10 wood".into(),
                )
            })?;
        self.economy.ledger.clear();
        self.levels[i] += 1;
        Ok(Event::Upgrade {
            player,
            level: self.levels[i],
        })
    }
    fn step(&mut self) -> Result<Event, String> {
        let mut next = self.economy.clone();
        next.step().map_err(|e| e.to_string())?;
        let flows: Vec<_> = self
            .levels
            .iter()
            .enumerate()
            .map(|(i, level)| settlement::Flow {
                settlement: i as u32,
                resource: settlement::Resource::Food,
                kind: settlement::LedgerKind::Production,
                delta: *level as i64,
            })
            .collect();
        next.apply_flows(next.tick, &flows)
            .map_err(|e| e.to_string())?;
        // The room journal replays ticks and upgrades; retain only current balances.
        next.ledger.clear();
        self.economy = next;
        Ok(Event::Tick {
            tick: self.economy.tick,
        })
    }
    fn private_for(&self, role: ClientRole) -> Option<PrivateView> {
        match role {
            ClientRole::Player(player) => {
                self.stockpiles
                    .get(&player)
                    .copied()
                    .map(|stockpile| PrivateView {
                        stockpile,
                        economy: self.view(player),
                    })
            }
            ClientRole::Spectator => None,
        }
    }

    fn snapshot_for(&self, role: ClientRole) -> ServerMessage {
        ServerMessage::Snapshot {
            protocol: PROTOCOL_VERSION,
            version: self.version,
            role: role.view(),
            regions: self.regions(),
            proposals: self.proposals_view(),
            private: self.private_for(role),
            outbound_queue: self.config.outbound_queue,
        }
    }

    fn deliver(&mut self, client_id: u64, message: ServerMessage) -> bool {
        let result = match self.clients.get(&client_id) {
            Some(client) => client.outbound.try_send(message),
            None => return false,
        };
        match result {
            Ok(()) => true,
            Err(mpsc::error::TrySendError::Full(_)) => {
                self.clients.remove(&client_id);
                self.metrics.add("evictions_total", 1);
                self.slow_evictions = self.slow_evictions.saturating_add(1);
                false
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {
                self.clients.remove(&client_id);
                false
            }
        }
    }

    fn send_error(
        &mut self,
        client_id: u64,
        request_id: Option<String>,
        code: &str,
        message: impl Into<String>,
    ) {
        self.metrics.reject(code);
        let message = ServerMessage::Error {
            protocol: PROTOCOL_VERSION,
            request_id,
            code: code.to_string(),
            message: message.into(),
        };
        if self.pending.is_empty() {
            let _ = self.deliver(client_id, message);
        } else {
            self.deferred.push((client_id, message));
        }
    }

    fn register(
        &mut self,
        client_id: u64,
        role: ClientRole,
        outbound: mpsc::Sender<ServerMessage>,
    ) -> Result<(), String> {
        if self.clients.contains_key(&client_id) {
            return Err("client id already registered".to_string());
        }
        if let ClientRole::Player(player) = role
            && !self.config.players.iter().any(|entry| entry.id == player)
        {
            return Err(format!("unknown player {player}"));
        }
        let snapshot = self.snapshot_for(role);
        outbound
            .try_send(snapshot)
            .map_err(|_| "client queue is unavailable".to_string())?;
        self.clients.insert(client_id, Client { role, outbound });
        Ok(())
    }

    fn commit_event(&mut self, event: Event, affected: &[u32]) {
        self.version = self.version.saturating_add(1);
        let private = affected
            .iter()
            .filter_map(|&player| {
                let view = self.private_for(ClientRole::Player(player))?;
                Some((player, view))
            })
            .collect();
        self.pending.push(PendingEvent {
            event,
            affected: affected.to_vec(),
            private,
        });
    }
    fn broadcast(&mut self, version: u64, pending: PendingEvent) {
        let PendingEvent {
            event,
            affected,
            private: views,
        } = pending;
        self.metrics.add("fanout_total", self.clients.len() as u64);
        let client_ids: Vec<u64> = self.clients.keys().copied().collect();
        for id in client_ids {
            let role = self.clients.get(&id).map(|client| client.role);
            let private = match role {
                Some(ClientRole::Player(player)) if affected.contains(&player) => views
                    .iter()
                    .find(|(id, _)| *id == player)
                    .map(|(_, view)| view.clone()),
                _ => None,
            };
            let message = ServerMessage::Update {
                protocol: PROTOCOL_VERSION,
                version,
                event: event.clone(),
                private,
            };
            let _ = self.deliver(id, message);
        }
    }

    fn apply_claim(&mut self, player: u32, region: u32) -> Result<Event, CommandError> {
        let Some(&stockpile) = self.stockpiles.get(&player) else {
            return Err(("forbidden".to_string(), "unknown player".to_string()));
        };
        let Some(&resource) = self.world.resources().get(region as usize) else {
            return Err((
                "invalid_region".to_string(),
                format!("region {region} does not exist"),
            ));
        };
        if stockpile < resource as i64 {
            return Err((
                "insufficient_resources".to_string(),
                format!("region {region} costs {resource}, but player {player} has {stockpile}"),
            ));
        }
        match self.world.claim(player, region) {
            Ok(()) => {
                self.stockpiles.insert(player, stockpile - resource as i64);
                Ok(Event::Claim {
                    player,
                    region,
                    owner: player,
                })
            }
            Err(ClaimError::Conflict { owner }) => Err((
                "conflict".to_string(),
                format!("region {region} is already owned by player {owner}"),
            )),
            Err(ClaimError::NotAdjacent) => Err((
                "not_adjacent".to_string(),
                "expansion must target a region adjacent to your territory".to_string(),
            )),
            Err(ClaimError::InvalidRegion) => Err((
                "invalid_region".to_string(),
                format!("region {region} does not exist"),
            )),
        }
    }

    fn create_proposal(&mut self, from: u32, to: u32, amount: i64) -> Result<Event, CommandError> {
        if from == to {
            return Err((
                "invalid_target".to_string(),
                "proposal target must differ from proposer".to_string(),
            ));
        }
        let Some(&from_stockpile) = self.stockpiles.get(&from) else {
            return Err(("forbidden".to_string(), "unknown proposer".to_string()));
        };
        if !self.stockpiles.contains_key(&to) {
            return Err((
                "invalid_target".to_string(),
                format!("unknown target player {to}"),
            ));
        }
        if amount <= 0 {
            return Err((
                "invalid_amount".to_string(),
                "amount must be positive".to_string(),
            ));
        }
        if from_stockpile < amount {
            return Err((
                "insufficient_resources".to_string(),
                format!("player {from} has {from_stockpile}, cannot offer {amount}"),
            ));
        }
        if self.pending_proposals.len() >= 1024 {
            return Err(("capacity".into(), "too many proposals".into()));
        }
        let proposal_id = self.next_proposal_id;
        self.next_proposal_id = self.next_proposal_id.saturating_add(1);
        self.pending_proposals.insert(
            proposal_id,
            Proposal {
                id: proposal_id,
                from,
                to,
                amount,
            },
        );
        Ok(Event::ProposalCreated {
            proposal_id,
            from,
            to,
            amount,
        })
    }

    fn accept_proposal(
        &mut self,
        actor: u32,
        proposal_id: u64,
    ) -> Result<(Event, Vec<u32>), CommandError> {
        let Some(proposal) = self.pending_proposals.get(&proposal_id).cloned() else {
            return Err((
                "unknown_proposal".to_string(),
                format!("proposal {proposal_id} does not exist"),
            ));
        };
        if actor != proposal.to {
            return Err((
                "forbidden".to_string(),
                "only the recipient can accept this proposal".to_string(),
            ));
        }
        let Some(&from_stockpile) = self.stockpiles.get(&proposal.from) else {
            return Err(("forbidden".to_string(), "unknown proposer".to_string()));
        };
        if from_stockpile < proposal.amount {
            return Err((
                "insufficient_resources".to_string(),
                format!(
                    "player {} cannot transfer {}",
                    proposal.from, proposal.amount
                ),
            ));
        }
        let to_stockpile = self.stockpiles.get(&proposal.to).copied().unwrap_or(0);
        if to_stockpile.checked_add(proposal.amount).is_none() {
            return Err(("invalid_amount".into(), "balance overflow".into()));
        }
        self.stockpiles
            .insert(proposal.from, from_stockpile - proposal.amount);
        self.stockpiles
            .insert(proposal.to, to_stockpile + proposal.amount);
        self.pending_proposals.remove(&proposal_id);
        Ok((
            Event::Transfer {
                proposal_id,
                from: proposal.from,
                to: proposal.to,
                amount: proposal.amount,
            },
            vec![proposal.from, proposal.to],
        ))
    }

    fn reject_proposal(&mut self, actor: u32, proposal_id: u64) -> Result<Event, CommandError> {
        let Some(proposal) = self.pending_proposals.get(&proposal_id).cloned() else {
            return Err((
                "unknown_proposal".to_string(),
                format!("proposal {proposal_id} does not exist"),
            ));
        };
        if actor != proposal.to && actor != proposal.from {
            return Err((
                "forbidden".to_string(),
                "only the proposer or recipient can reject this proposal".to_string(),
            ));
        }
        self.pending_proposals.remove(&proposal_id);
        Ok(Event::ProposalRejected {
            proposal_id,
            from: proposal.from,
            to: proposal.to,
        })
    }

    fn bot_claim_candidate(&self, bot: u32) -> Option<u32> {
        let stockpile = *self.stockpiles.get(&bot)?;
        let owners = self.world.owners();
        let owns_any = owners.contains(&Some(bot));
        (0..self.world.region_count() as u32)
            .filter(|&region| {
                let index = region as usize;
                owners[index].is_none()
                    && self.world.resources()[index] as i64 <= stockpile
                    && (!owns_any
                        || self
                            .world
                            .region_neighbours(region)
                            .map(|neighbors| {
                                neighbors
                                    .iter()
                                    .any(|neighbor| owners[*neighbor as usize] == Some(bot))
                            })
                            .unwrap_or(false))
            })
            .min()
    }

    fn bot_tick(&mut self) {
        let bots = self.bot_ids.clone();
        for bot in bots {
            if !self.stockpiles.contains_key(&bot) {
                continue;
            }
            let pending_to_bot = self
                .pending_proposals
                .values()
                .find(|proposal| proposal.to == bot)
                .cloned();
            if let Some(proposal) = pending_to_bot {
                match self.accept_proposal(bot, proposal.id) {
                    Ok((event, affected)) => {
                        self.commit_event(event, &affected);
                        continue;
                    }
                    Err((code, _)) if code == "insufficient_resources" => {
                        if let Ok(event) = self.reject_proposal(bot, proposal.id) {
                            self.commit_event(event, &[]);
                            continue;
                        }
                    }
                    Err(_) => {}
                }
            }
            if let Some(region) = self.bot_claim_candidate(bot)
                && let Ok(event) = self.apply_claim(bot, region)
            {
                self.commit_event(event, &[bot]);
                continue;
            }
            let stockpile = self.stockpiles.get(&bot).copied().unwrap_or(0);
            if stockpile > 2000 {
                let mut others: Vec<u32> = self
                    .stockpiles
                    .keys()
                    .copied()
                    .filter(|id| *id != bot)
                    .collect();
                others.sort_unstable();
                if let Some(&to) = others.first() {
                    let amount = 100.min(stockpile - 1000).max(1);
                    if let Ok(event) = self.create_proposal(bot, to, amount) {
                        self.commit_event(event, &[]);
                    }
                }
            }
        }
    }

    fn handle_command(&mut self, client_id: u64, message: ClientMessage) {
        let Some(role) = self.clients.get(&client_id).map(|client| client.role) else {
            return;
        };
        let ClientMessage::Command {
            id,
            action,
            region,
            to,
            amount,
            proposal_id,
        } = message;
        let request_id = id.map(|value| value.chars().take(MAX_REQUEST_ID_CHARS).collect());
        let player = match role {
            ClientRole::Player(player) => player,
            ClientRole::Spectator => {
                self.send_error(
                    client_id,
                    request_id,
                    "forbidden",
                    "spectators cannot submit commands",
                );
                return;
            }
        };
        let result: Result<(Event, Vec<u32>), CommandError> = match action.as_str() {
            "upgrade" => self.upgrade(player).map(|e| (e, vec![player])),
            "claim" => {
                let Some(region) = region else {
                    self.send_error(
                        client_id,
                        request_id,
                        "invalid_command",
                        "claim requires a region id",
                    );
                    return;
                };
                self.apply_claim(player, region)
                    .map(|event| (event, vec![player]))
            }
            "propose_transfer" => {
                let (Some(to), Some(amount)) = (to, amount) else {
                    self.send_error(
                        client_id,
                        request_id,
                        "invalid_command",
                        "propose_transfer requires to and amount",
                    );
                    return;
                };
                self.create_proposal(player, to, amount)
                    .map(|event| (event, Vec::new()))
            }
            "accept_proposal" => {
                let Some(proposal_id) = proposal_id else {
                    self.send_error(
                        client_id,
                        request_id,
                        "invalid_command",
                        "accept_proposal requires proposal_id",
                    );
                    return;
                };
                self.accept_proposal(player, proposal_id)
            }
            "reject_proposal" => {
                let Some(proposal_id) = proposal_id else {
                    self.send_error(
                        client_id,
                        request_id,
                        "invalid_command",
                        "reject_proposal requires proposal_id",
                    );
                    return;
                };
                self.reject_proposal(player, proposal_id)
                    .map(|event| (event, Vec::new()))
            }
            _ => {
                self.send_error(
                    client_id,
                    request_id,
                    "unsupported_action",
                    format!(
                        "unsupported action {action:?}; expected claim, propose_transfer, accept_proposal or reject_proposal"
                    ),
                );
                return;
            }
        };
        match result {
            Ok((event, affected)) => self.commit_event(event, &affected),
            Err((code, message)) => self.send_error(client_id, request_id, &code, message),
        }
    }

    fn stats(&self) -> SessionStats {
        SessionStats {
            version: self.version,
            clients: self.clients.len(),
            slow_evictions: self.slow_evictions,
            checksum: self.world.checksum(),
        }
    }

    fn audit(&self) -> SessionAudit {
        SessionAudit {
            tick: self.economy.tick,
            economy: self.realms.keys().map(|&id| (id, self.view(id))).collect(),
            next_proposal_id: self.next_proposal_id,
            version: self.version,
            owners: self.world.owners().to_vec(),
            stockpiles: self
                .stockpiles
                .iter()
                .map(|(id, stockpile)| (*id, *stockpile))
                .collect(),
            proposals: self.proposals_view(),
            slow_evictions: self.slow_evictions,
            checksum: self.world.checksum(),
        }
    }
}

pub fn spawn_session(config: SessionConfig) -> Result<SessionHandle, String> {
    start(SessionState::new(config)?, None, Batching::default())
}
/// Work collected while a batch is open: replies owed to timers and the count
/// of accepted client commands, both released only after the commit.
#[derive(Default)]
struct Batch {
    done: Vec<oneshot::Sender<()>>,
    accepted: u64,
}

impl Batch {
    /// Commit the open batch, then broadcast its events and release deferred
    /// errors and replies. Returns false if the room must stop.
    async fn flush(&mut self, state: &mut SessionState, store: &Option<Store>) -> bool {
        if !state.pending.is_empty() {
            let mut version = state.version - state.pending.len() as u64;
            if let Some(store) = store {
                let now = std::time::Instant::now();
                match store.commit(state, version).await {
                    Ok(Some(checkpoint)) => {
                        state.checkpoint_version = checkpoint;
                        state.metrics.add("checkpoints_total", 1);
                        store.spawn_compaction(state.config.clone(), state.metrics.clone());
                    }
                    Ok(None) => {}
                    Err(err) => {
                        eprintln!("room stopped before broadcast: {err}");
                        return false;
                    }
                }
                state.metrics.add(
                    "commit_microseconds_total",
                    now.elapsed().as_micros() as u64,
                );
                state.metrics.add("commits_total", 1);
                state
                    .metrics
                    .add("committed_events_total", state.pending.len() as u64);
            }
            state.metrics.add("accepted_total", self.accepted);
            for pending in std::mem::take(&mut state.pending) {
                version += 1;
                state.metrics.add("world_version", 1);
                state.broadcast(version, pending);
            }
        }
        for (client_id, message) in std::mem::take(&mut state.deferred) {
            let _ = state.deliver(client_id, message);
        }
        for reply in self.done.drain(..) {
            let _ = reply.send(());
        }
        self.accepted = 0;
        true
    }
}

fn start(
    state: SessionState,
    store: Option<Store>,
    batching: Batching,
) -> Result<SessionHandle, String> {
    let bot_interval = state.config.bot_interval_ms;
    let tick_interval = state.config.tick_interval_ms;
    state.metrics.add("world_version", state.version);
    let (commands, mut receiver) = mpsc::channel(COMMAND_QUEUE_CAPACITY);
    tokio::spawn(async move {
        let mut state = state;
        let mut batch = Batch::default();
        'actor: while let Some(first) = receiver.recv().await {
            let deadline = tokio::time::Instant::now() + batching.max_wait;
            let mut next = Some(first);
            while let Some(command) = next.take() {
                // Anything that reads state for someone else sees committed state only.
                let reads = matches!(
                    command,
                    SessionCommand::Register { .. }
                        | SessionCommand::Stats { .. }
                        | SessionCommand::Audit { .. }
                        | SessionCommand::Checkpoint { .. }
                );
                if reads && !state.pending.is_empty() && !batch.flush(&mut state, &store).await {
                    break 'actor;
                }
                let before = state.pending.len();
                let human = matches!(command, SessionCommand::Client { .. });
                match command {
                    SessionCommand::Economy(reply) => {
                        let start = std::time::Instant::now();
                        let Ok(event) = state.step() else {
                            break 'actor;
                        };
                        let ids: Vec<_> = state.realms.keys().copied().collect();
                        state.commit_event(event, &ids);
                        state.metrics.add(
                            "tick_microseconds_total",
                            start.elapsed().as_micros() as u64,
                        );
                        state.metrics.add("ticks_total", 1);
                        batch.done.extend(reply);
                    }
                    SessionCommand::Register {
                        client_id,
                        role,
                        outbound,
                        reply,
                    } => {
                        let result = state.register(client_id, role, outbound);
                        let _ = reply.send(result);
                    }
                    SessionCommand::Client { client_id, message } => {
                        state.handle_command(client_id, message)
                    }
                    SessionCommand::ProtocolError {
                        client_id,
                        code,
                        message,
                    } => state.send_error(client_id, None, &code, message),
                    SessionCommand::Disconnect { client_id } => {
                        state.clients.remove(&client_id);
                    }
                    SessionCommand::Stats { reply } => {
                        let _ = reply.send(state.stats());
                    }
                    SessionCommand::BotTick { reply } => {
                        state.bot_tick();
                        batch.done.extend(reply);
                    }
                    SessionCommand::Audit { reply } => {
                        let _ = reply.send(state.audit());
                    }
                    SessionCommand::Checkpoint { reply } => {
                        let result = match &store {
                            Some(store) if state.version > state.checkpoint_version => {
                                let result = store.checkpoint(&state).await;
                                if result.is_ok() {
                                    state.checkpoint_version = state.version;
                                    state.metrics.add("checkpoints_total", 1);
                                }
                                result
                            }
                            _ => Ok(()),
                        };
                        let _ = reply.send(result);
                    }
                }
                if human && state.pending.len() > before {
                    batch.accepted += 1;
                }
                if state.pending.len() >= batching.max_events {
                    break;
                }
                // Take what is already queued; wait only if configured and a batch is open.
                next = match receiver.try_recv() {
                    Ok(command) => Some(command),
                    Err(_) if state.pending.is_empty() || batching.max_wait.is_zero() => None,
                    Err(_) => tokio::time::timeout_at(deadline, receiver.recv())
                        .await
                        .ok()
                        .flatten(),
                };
            }
            if !batch.flush(&mut state, &store).await {
                break;
            }
        }
    });
    for (interval, economic) in [(bot_interval, false), (tick_interval, true)] {
        let Some(ms) = interval else { continue };
        let weak = commands.downgrade();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(ms));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            ticker.tick().await;
            loop {
                ticker.tick().await;
                let Some(sender) = weak.upgrade() else {
                    break;
                };
                if sender
                    .send(if economic {
                        SessionCommand::Economy(None)
                    } else {
                        SessionCommand::BotTick { reply: None }
                    })
                    .await
                    .is_err()
                {
                    break;
                }
            }
        });
    }
    Ok(SessionHandle { commands })
}

impl SessionHandle {
    pub async fn economy_tick(&self) -> Result<(), String> {
        let (tx, rx) = oneshot::channel();
        self.commands
            .send(SessionCommand::Economy(Some(tx)))
            .await
            .map_err(|_| "room stopped")?;
        rx.await.map_err(|_| "room stopped".into())
    }
    pub async fn register(
        &self,
        client_id: u64,
        role: ClientRole,
        outbound: mpsc::Sender<ServerMessage>,
    ) -> Result<(), String> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.commands
            .send(SessionCommand::Register {
                client_id,
                role,
                outbound,
                reply: reply_tx,
            })
            .await
            .map_err(|_| "session actor stopped".to_string())?;
        reply_rx
            .await
            .map_err(|_| "session actor stopped".to_string())?
    }

    pub async fn send_command(&self, client_id: u64, message: ClientMessage) -> Result<(), String> {
        self.commands
            .send(SessionCommand::Client { client_id, message })
            .await
            .map_err(|_| "session actor stopped".to_string())
    }

    pub async fn send_protocol_error(
        &self,
        client_id: u64,
        code: &str,
        message: impl Into<String>,
    ) -> Result<(), String> {
        self.commands
            .send(SessionCommand::ProtocolError {
                client_id,
                code: code.to_string(),
                message: message.into(),
            })
            .await
            .map_err(|_| "session actor stopped".to_string())
    }

    pub async fn disconnect(&self, client_id: u64) -> Result<(), String> {
        self.commands
            .send(SessionCommand::Disconnect { client_id })
            .await
            .map_err(|_| "session actor stopped".to_string())
    }

    pub async fn stats(&self) -> Result<SessionStats, String> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.commands
            .send(SessionCommand::Stats { reply: reply_tx })
            .await
            .map_err(|_| "session actor stopped".to_string())?;
        reply_rx
            .await
            .map_err(|_| "session actor stopped".to_string())
    }

    pub async fn bot_tick(&self) -> Result<(), String> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.commands
            .send(SessionCommand::BotTick {
                reply: Some(reply_tx),
            })
            .await
            .map_err(|_| "session actor stopped".to_string())?;
        reply_rx
            .await
            .map_err(|_| "session actor stopped".to_string())
    }

    /// Write a durable checkpoint at the current version (no-op in memory).
    pub async fn checkpoint(&self) -> Result<(), String> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.commands
            .send(SessionCommand::Checkpoint { reply: reply_tx })
            .await
            .map_err(|_| "session actor stopped".to_string())?;
        reply_rx
            .await
            .map_err(|_| "session actor stopped".to_string())?
    }

    pub async fn audit(&self) -> Result<SessionAudit, String> {
        let (reply_tx, reply_rx) = oneshot::channel();
        self.commands
            .send(SessionCommand::Audit { reply: reply_tx })
            .await
            .map_err(|_| "session actor stopped".to_string())?;
        reply_rx
            .await
            .map_err(|_| "session actor stopped".to_string())
    }
}

#[derive(Debug, Deserialize)]
struct ConnectQuery {
    room: Option<String>,
    role: Option<String>,
    id: Option<u32>,
}

fn parse_role(
    query: &ConnectQuery,
    config: &SessionConfig,
) -> Result<ClientRole, (StatusCode, &'static str)> {
    match query.role.as_deref() {
        Some("spectator") => Ok(ClientRole::Spectator),
        Some("player") => {
            let Some(id) = query.id else {
                return Err((StatusCode::BAD_REQUEST, "player requires an id"));
            };
            if config.players.iter().any(|player| player.id == id) {
                Ok(ClientRole::Player(id))
            } else {
                Err((StatusCode::FORBIDDEN, "unknown player"))
            }
        }
        _ => Err((StatusCode::BAD_REQUEST, "role must be player or spectator")),
    }
}

async fn index() -> Json<serde_json::Value> {
    Json(serde_json::json!({
        "service": "formicarium-server",
        "protocol": PROTOCOL_VERSION,
        "health": "/health",
        "websocket": ["/ws?role=player&id=1", "/ws?role=player&id=2", "/ws?role=spectator"]
    }))
}

async fn health() -> Json<serde_json::Value> {
    Json(serde_json::json!({"status": "ok"}))
}

async fn handle_socket(socket: WebSocket, state: lobby::SocketState, role: ClientRole) {
    let (mut sink, mut stream) = socket.split();
    // One committed batch is broadcast at once, so the queue holds a full batch
    // (plus a held rejection) on top of the configured slow-reader slack.
    // Without this, every batch larger than outbound_queue evicted fast clients.
    let capacity = state
        .config
        .outbound_queue
        .max(1)
        .saturating_add(state.batch_events)
        .saturating_add(1);
    let (outbound_tx, mut outbound_rx) = mpsc::channel::<ServerMessage>(capacity);
    let client_id = state.next_client_id.fetch_add(1, Ordering::Relaxed);
    if state
        .session
        .register(client_id, role, outbound_tx)
        .await
        .is_err()
    {
        return;
    }

    let writer = tokio::spawn(async move {
        while let Some(message) = outbound_rx.recv().await {
            let Ok(text) = serde_json::to_string(&message) else {
                continue;
            };
            let sent =
                tokio::time::timeout(WRITER_SEND_TIMEOUT, sink.send(Message::Text(text.into())))
                    .await;
            if !matches!(sent, Ok(Ok(()))) {
                break;
            }
        }
        let _ = sink.close().await;
    });

    let mut window = std::time::Instant::now();
    let mut count = 0;
    let mut check = tokio::time::interval(Duration::from_millis(500));
    loop {
        let frame = tokio::select! {
            _=check.tick()=>{if writer.is_finished() || !state.valid(){break;}continue;},
            frame=stream.next()=>match frame {Some(frame)=>frame,None=>break},
        };
        if !state.valid() {
            break;
        }
        if window.elapsed() >= Duration::from_secs(1) {
            window = std::time::Instant::now();
            count = 0;
        }
        count += 1;
        if count > state.rate {
            state.metrics.reject("rate_limit");
            break;
        }
        match frame {
            Ok(Message::Text(text)) => match serde_json::from_str::<ClientMessage>(text.as_str()) {
                Ok(message) => {
                    if state
                        .session
                        .send_command(client_id, message)
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
                Err(_) => {
                    if state
                        .session
                        .send_protocol_error(
                            client_id,
                            "invalid_command",
                            "message must be a JSON command with type command, action and region",
                        )
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            },
            Ok(Message::Binary(_)) => {
                if state
                    .session
                    .send_protocol_error(
                        client_id,
                        "invalid_command",
                        "binary messages are not supported",
                    )
                    .await
                    .is_err()
                {
                    break;
                }
            }
            Ok(Message::Close(_)) | Err(_) => break,
            Ok(_) => {}
        }
    }

    let _ = state.session.disconnect(client_id).await;
    writer.abort();
    let _ = writer.await;
}

fn router(session: SessionHandle, config: SessionConfig) -> Router {
    lobby::local(session, config)
}
pub async fn serve(listener: TcpListener, config: SessionConfig) -> Result<(), String> {
    if !listener
        .local_addr()
        .map_err(|e| e.to_string())?
        .ip()
        .is_loopback()
    {
        return Err("test/demo listener requires loopback".into());
    }
    let session = spawn_session(config.clone())?;
    let app = router(session, config);
    axum::serve(low_latency(listener), app)
        .await
        .map_err(|error| format!("server failed: {error}"))
}

/// Disable Nagle's algorithm on accepted sockets. Small WebSocket frames
/// otherwise wait for delayed ACKs (~40 ms on Linux), which dominated p95.
pub fn low_latency(
    listener: TcpListener,
) -> impl axum::serve::Listener<Io = tokio::net::TcpStream, Addr = std::net::SocketAddr> {
    use axum::serve::ListenerExt;
    listener.tap_io(|stream| {
        let _ = stream.set_nodelay(true);
    })
}
