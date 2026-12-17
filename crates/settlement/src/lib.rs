//! Deterministic, dependency-free settlement economy for Formicarium.
//!
//! Settlements advance in integer ticks. Population, production and consumption
//! are computed from a seed and the tick number; no clock or thread is involved.
//! Every stock change goes through a ledger and is applied atomically: a flow
//! batch that would produce a negative balance leaves state and ledger untouched.

use std::fmt;
use std::fmt::Write;

/// All resources tracked by the economy. The array index matches `Resource::index`.
pub const RESOURCES: [Resource; 2] = [Resource::Food, Resource::Wood];
/// Maximum number of settlements accepted by a [`Config`].
pub const MAX_SETTLEMENTS: u32 = 64;
/// Default seed used by [`Config::default`].
pub const DEFAULT_SEED: u64 = 0x5eed_0004;

/// Resource stored and traded by settlements.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Resource {
    Food,
    Wood,
}

impl Resource {
    /// Index in a stock array.
    pub const fn index(self) -> usize {
        match self {
            Resource::Food => 0,
            Resource::Wood => 1,
        }
    }

    /// Canonical name used in serialization.
    pub const fn as_str(self) -> &'static str {
        match self {
            Resource::Food => "food",
            Resource::Wood => "wood",
        }
    }

    /// Parse a canonical resource name.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "food" => Some(Resource::Food),
            "wood" => Some(Resource::Wood),
            _ => None,
        }
    }
}

/// Direction of a ledger entry: a source adds stock, a sink removes it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum LedgerKind {
    Production,
    Consumption,
}

impl LedgerKind {
    /// Canonical name used in serialization.
    pub const fn as_str(self) -> &'static str {
        match self {
            LedgerKind::Production => "production",
            LedgerKind::Consumption => "consumption",
        }
    }

    /// Parse a canonical ledger kind name.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "production" => Some(LedgerKind::Production),
            "consumption" => Some(LedgerKind::Consumption),
            _ => None,
        }
    }
}

/// Economy parameters. Part of both state and log serialization.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    pub seed: u64,
    pub settlement_count: u32,
    pub starting_population: u64,
    pub max_population: u64,
    pub starting_food: i64,
    pub starting_wood: i64,
    /// Base food produced per person per tick.
    pub food_yield: i64,
    /// Base wood produced per person per tick.
    pub wood_yield: i64,
    /// Food consumed per person per tick.
    pub food_consumption: i64,
    /// Extra food consumed by one population growth event.
    pub growth_food_cost: i64,
    /// Population grows at most once every `growth_period` ticks.
    pub growth_period: u64,
    /// Production bonus is drawn from `0..=variation`.
    pub variation: u64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            seed: DEFAULT_SEED,
            settlement_count: 2,
            starting_population: 10,
            max_population: 1_000,
            starting_food: 50,
            starting_wood: 20,
            food_yield: 2,
            wood_yield: 1,
            food_consumption: 1,
            growth_food_cost: 5,
            growth_period: 5,
            variation: 1,
        }
    }
}

impl Config {
    /// Validate ranges that keep all arithmetic well-defined.
    pub fn validate(&self) -> Result<(), SettlementError> {
        if self.settlement_count == 0 || self.settlement_count > MAX_SETTLEMENTS {
            return Err(SettlementError::InvalidConfig(
                "settlement_count must be between 1 and MAX_SETTLEMENTS",
            ));
        }
        if self.starting_population == 0 {
            return Err(SettlementError::InvalidConfig(
                "starting_population must be positive",
            ));
        }
        if self.max_population < self.starting_population {
            return Err(SettlementError::InvalidConfig(
                "max_population must be at least starting_population",
            ));
        }
        if self.starting_food < 0 || self.starting_wood < 0 {
            return Err(SettlementError::InvalidConfig(
                "starting stocks must be non-negative",
            ));
        }
        if self.food_yield < 0 || self.wood_yield < 0 || self.food_consumption < 0 {
            return Err(SettlementError::InvalidConfig(
                "yields and consumption must be non-negative",
            ));
        }
        if self.growth_food_cost < 0 {
            return Err(SettlementError::InvalidConfig(
                "growth_food_cost must be non-negative",
            ));
        }
        if self.growth_period == 0 {
            return Err(SettlementError::InvalidConfig(
                "growth_period must be positive",
            ));
        }
        if self.variation > i64::MAX as u64 {
            return Err(SettlementError::InvalidConfig(
                "variation must fit in a signed 64-bit integer",
            ));
        }
        Ok(())
    }

    fn fields(&self) -> String {
        format!(
            "{} {} {} {} {} {} {} {} {} {} {} {}",
            self.seed,
            self.settlement_count,
            self.starting_population,
            self.max_population,
            self.starting_food,
            self.starting_wood,
            self.food_yield,
            self.wood_yield,
            self.food_consumption,
            self.growth_food_cost,
            self.growth_period,
            self.variation
        )
    }

    fn parse_fields(rest: &str) -> Result<Self, SettlementError> {
        let parts: Vec<&str> = rest.split_whitespace().collect();
        if parts.len() != 12 {
            return Err(SettlementError::InvalidState(
                "config line must contain 12 fields".into(),
            ));
        }
        let config = Self {
            seed: parse_u64(parts[0], "config seed")?,
            settlement_count: parse_u32(parts[1], "config settlement_count")?,
            starting_population: parse_u64(parts[2], "config starting_population")?,
            max_population: parse_u64(parts[3], "config max_population")?,
            starting_food: parse_i64(parts[4], "config starting_food")?,
            starting_wood: parse_i64(parts[5], "config starting_wood")?,
            food_yield: parse_i64(parts[6], "config food_yield")?,
            wood_yield: parse_i64(parts[7], "config wood_yield")?,
            food_consumption: parse_i64(parts[8], "config food_consumption")?,
            growth_food_cost: parse_i64(parts[9], "config growth_food_cost")?,
            growth_period: parse_u64(parts[10], "config growth_period")?,
            variation: parse_u64(parts[11], "config variation")?,
        };
        config.validate()?;
        Ok(config)
    }
}

/// A settlement's population and per-resource balances.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Settlement {
    pub id: u32,
    pub population: u64,
    /// `[food, wood]`, always non-negative.
    pub stocks: [i64; 2],
}

/// One stock change request. Production deltas are positive; consumption deltas
/// are negative. Zero deltas are accepted as no-ops.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Flow {
    pub settlement: u32,
    pub resource: Resource,
    pub kind: LedgerKind,
    pub delta: i64,
}

/// A committed ledger entry. `amount` is the positive magnitude of the change.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LedgerEntry {
    pub tick: u64,
    pub settlement: u32,
    pub resource: Resource,
    pub kind: LedgerKind,
    pub amount: i64,
}

/// Logged flows for a single tick.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TickRecord {
    pub tick: u64,
    pub flows: Vec<Flow>,
}

/// Economic summary for one settlement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SettlementSummary {
    pub settlement: u32,
    pub population: u64,
    pub stocks: [i64; 2],
    pub production: [i64; 2],
    pub consumption: [i64; 2],
}

/// Economic summary for all settlements plus totals.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EconomicSummary {
    pub tick: u64,
    pub settlements: Vec<SettlementSummary>,
    pub total_population: u64,
    pub total_stocks: [i64; 2],
    pub total_production: [i64; 2],
    pub total_consumption: [i64; 2],
}

/// Result of a successful replay comparison.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplayReport {
    pub ticks: u64,
    pub settlement_count: usize,
    pub summary: EconomicSummary,
    pub balances_match: bool,
}

/// All errors returned by the crate. Every error is non-mutating.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SettlementError {
    InvalidConfig(&'static str),
    UnknownSettlement(u32),
    InvalidFlow(&'static str),
    Overflow(&'static str),
    NegativeStock {
        settlement: u32,
        resource: Resource,
        attempted: i64,
        available: i64,
    },
    InvalidState(String),
    InvalidLog(String),
    ReplayMismatch(String),
}

impl fmt::Display for SettlementError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SettlementError::InvalidConfig(message) => write!(f, "invalid config: {message}"),
            SettlementError::UnknownSettlement(id) => write!(f, "unknown settlement {id}"),
            SettlementError::InvalidFlow(message) => write!(f, "invalid flow: {message}"),
            SettlementError::Overflow(context) => write!(f, "arithmetic overflow in {context}"),
            SettlementError::NegativeStock {
                settlement,
                resource,
                attempted,
                available,
            } => write!(
                f,
                "settlement {settlement} would have negative {} ({attempted}, available {available})",
                resource.as_str()
            ),
            SettlementError::InvalidState(message) => write!(f, "invalid state: {message}"),
            SettlementError::InvalidLog(message) => write!(f, "invalid log: {message}"),
            SettlementError::ReplayMismatch(message) => write!(f, "replay mismatch: {message}"),
        }
    }
}

impl std::error::Error for SettlementError {}

/// Snapshot of the deterministic settlement economy.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct State {
    pub config: Config,
    pub tick: u64,
    pub settlements: Vec<Settlement>,
    pub ledger: Vec<LedgerEntry>,
}

impl State {
    /// Build the initial state at tick 0.
    pub fn new(config: Config) -> Result<Self, SettlementError> {
        config.validate()?;
        let settlements = (0..config.settlement_count)
            .map(|id| Settlement {
                id,
                population: config.starting_population,
                stocks: [config.starting_food, config.starting_wood],
            })
            .collect();
        Ok(Self {
            config,
            tick: 0,
            settlements,
            ledger: Vec::new(),
        })
    }

    /// Apply a batch of flows atomically. If any resulting stock would be
    /// negative (or any flow is invalid), no stock and no ledger entry changes.
    pub fn apply_flows(&mut self, tick: u64, flows: &[Flow]) -> Result<(), SettlementError> {
        let mut next: Vec<[i64; 2]> = self.settlements.iter().map(|s| s.stocks).collect();
        let mut entries = Vec::with_capacity(flows.len());

        for flow in flows {
            let index = flow.settlement as usize;
            if index >= self.settlements.len() {
                return Err(SettlementError::UnknownSettlement(flow.settlement));
            }
            match flow.kind {
                LedgerKind::Production if flow.delta < 0 => {
                    return Err(SettlementError::InvalidFlow(
                        "production delta must be non-negative",
                    ));
                }
                LedgerKind::Consumption if flow.delta > 0 => {
                    return Err(SettlementError::InvalidFlow(
                        "consumption delta must be non-positive",
                    ));
                }
                _ => {}
            }
            if flow.delta == 0 {
                continue;
            }

            let resource_index = flow.resource.index();
            let current = next[index][resource_index];
            let updated = current
                .checked_add(flow.delta)
                .ok_or(SettlementError::Overflow("stock balance"))?;
            if updated < 0 {
                return Err(SettlementError::NegativeStock {
                    settlement: flow.settlement,
                    resource: flow.resource,
                    attempted: updated,
                    available: current,
                });
            }
            next[index][resource_index] = updated;
            let amount = match flow.kind {
                LedgerKind::Production => flow.delta,
                LedgerKind::Consumption => flow
                    .delta
                    .checked_neg()
                    .ok_or(SettlementError::Overflow("consumption magnitude"))?,
            };
            entries.push(LedgerEntry {
                tick,
                settlement: flow.settlement,
                resource: flow.resource,
                kind: flow.kind,
                amount,
            });
        }

        for (settlement, stocks) in self.settlements.iter_mut().zip(next) {
            settlement.stocks = stocks;
        }
        self.ledger.extend(entries);
        Ok(())
    }

    /// Advance exactly one tick using the deterministic policy. On error the
    /// state is left untouched.
    pub fn step(&mut self) -> Result<TickRecord, SettlementError> {
        let tick = self
            .tick
            .checked_add(1)
            .ok_or(SettlementError::Overflow("tick"))?;
        let mut flows = Vec::new();
        let mut populations = Vec::with_capacity(self.settlements.len());

        for settlement in &self.settlements {
            let id = settlement.id;
            let population = settlement.population;
            let population_i64 =
                i64::try_from(population).map_err(|_| SettlementError::Overflow("population"))?;
            let growth_cost = self.config.growth_food_cost;

            let food_bonus = draw_bonus(
                self.config.seed,
                id,
                tick,
                Resource::Food,
                self.config.variation,
            );
            let wood_bonus = draw_bonus(
                self.config.seed,
                id,
                tick,
                Resource::Wood,
                self.config.variation,
            );

            let food_production = scale_add(
                population_i64,
                self.config.food_yield,
                i64::try_from(food_bonus)
                    .map_err(|_| SettlementError::Overflow("food variation"))?,
                "food production",
            )?;
            let wood_production = scale_add(
                population_i64,
                self.config.wood_yield,
                i64::try_from(wood_bonus)
                    .map_err(|_| SettlementError::Overflow("wood variation"))?,
                "wood production",
            )?;
            let demand = scale_add(population_i64, self.config.food_consumption, 0, "demand")?;

            let available_food = settlement.stocks[Resource::Food.index()]
                .checked_add(food_production)
                .ok_or(SettlementError::Overflow("food balance"))?;
            let consumed = demand.min(available_food);
            let remaining_food = available_food - consumed;
            let starved = consumed < demand;

            let mut consumption = consumed;
            let next_population = if starved {
                population.saturating_sub(1)
            } else if tick.is_multiple_of(self.config.growth_period)
                && population < self.config.max_population
                && remaining_food >= growth_cost
            {
                consumption = consumption
                    .checked_add(growth_cost)
                    .ok_or(SettlementError::Overflow("consumption"))?;
                population
                    .checked_add(1)
                    .ok_or(SettlementError::Overflow("population"))?
            } else {
                population
            };

            if food_production > 0 {
                flows.push(Flow {
                    settlement: id,
                    resource: Resource::Food,
                    kind: LedgerKind::Production,
                    delta: food_production,
                });
            }
            if wood_production > 0 {
                flows.push(Flow {
                    settlement: id,
                    resource: Resource::Wood,
                    kind: LedgerKind::Production,
                    delta: wood_production,
                });
            }
            if consumption > 0 {
                flows.push(Flow {
                    settlement: id,
                    resource: Resource::Food,
                    kind: LedgerKind::Consumption,
                    delta: consumption
                        .checked_neg()
                        .ok_or(SettlementError::Overflow("consumption"))?,
                });
            }
            populations.push(next_population);
        }

        self.apply_flows(tick, &flows)?;
        for (settlement, population) in self.settlements.iter_mut().zip(populations) {
            settlement.population = population;
        }
        self.tick = tick;
        Ok(TickRecord { tick, flows })
    }

    /// Aggregate current balances, population and ledger totals per settlement
    /// and globally.
    pub fn economic_summary(&self) -> EconomicSummary {
        let mut settlements = Vec::with_capacity(self.settlements.len());
        let mut total_population = 0_u64;
        let mut total_stocks = [0_i64; 2];
        let mut total_production = [0_i64; 2];
        let mut total_consumption = [0_i64; 2];

        for settlement in &self.settlements {
            let mut production = [0_i64; 2];
            let mut consumption = [0_i64; 2];
            for entry in self
                .ledger
                .iter()
                .filter(|entry| entry.settlement == settlement.id)
            {
                let index = entry.resource.index();
                match entry.kind {
                    LedgerKind::Production => production[index] += entry.amount,
                    LedgerKind::Consumption => consumption[index] += entry.amount,
                }
            }
            total_population += settlement.population;
            for index in 0..RESOURCES.len() {
                total_stocks[index] += settlement.stocks[index];
                total_production[index] += production[index];
                total_consumption[index] += consumption[index];
            }
            settlements.push(SettlementSummary {
                settlement: settlement.id,
                population: settlement.population,
                stocks: settlement.stocks,
                production,
                consumption,
            });
        }

        EconomicSummary {
            tick: self.tick,
            settlements,
            total_population,
            total_stocks,
            total_production,
            total_consumption,
        }
    }

    /// Serialize state to the canonical versioned text format with a checksum.
    pub fn to_canonical(&self) -> String {
        let mut body = String::new();
        let _ = writeln!(body, "state v1");
        let _ = writeln!(body, "config {}", self.config.fields());
        let _ = writeln!(body, "tick {}", self.tick);
        for settlement in &self.settlements {
            let _ = writeln!(
                body,
                "settlement {} {} {} {}",
                settlement.id, settlement.population, settlement.stocks[0], settlement.stocks[1]
            );
        }
        for entry in &self.ledger {
            let _ = writeln!(
                body,
                "ledger {} {} {} {} {}",
                entry.tick,
                entry.settlement,
                entry.resource.as_str(),
                entry.kind.as_str(),
                entry.amount
            );
        }
        append_checksum(body)
    }

    /// Parse canonical state text, verifying checksum and invariants.
    pub fn from_canonical(text: &str) -> Result<Self, SettlementError> {
        let body = verify_checksum(text, true)?;
        let mut lines = body.lines();
        let header = lines
            .next()
            .ok_or_else(|| SettlementError::InvalidState("missing header".into()))?;
        if header != "state v1" {
            return Err(SettlementError::InvalidState("bad header".into()));
        }
        let config_line = lines
            .next()
            .and_then(|line| line.strip_prefix("config "))
            .ok_or_else(|| SettlementError::InvalidState("missing config line".into()))?;
        let config = Config::parse_fields(config_line)?;
        let tick_line = lines
            .next()
            .and_then(|line| line.strip_prefix("tick "))
            .ok_or_else(|| SettlementError::InvalidState("missing tick line".into()))?;
        let tick = parse_u64(tick_line.trim(), "state tick")?;

        let mut settlements = Vec::new();
        let mut ledger = Vec::new();
        let mut in_ledger = false;
        for line in lines {
            if let Some(rest) = line.strip_prefix("settlement ") {
                if in_ledger {
                    return Err(SettlementError::InvalidState(
                        "settlement line after ledger entries".into(),
                    ));
                }
                let parts: Vec<&str> = rest.split_whitespace().collect();
                if parts.len() != 4 {
                    return Err(SettlementError::InvalidState(
                        "settlement line must contain 4 fields".into(),
                    ));
                }
                let id = parse_u32(parts[0], "settlement id")?;
                let population = parse_u64(parts[1], "settlement population")?;
                let food = parse_i64(parts[2], "settlement food")?;
                let wood = parse_i64(parts[3], "settlement wood")?;
                if food < 0 || wood < 0 {
                    return Err(SettlementError::InvalidState(
                        "settlement stocks must be non-negative".into(),
                    ));
                }
                settlements.push(Settlement {
                    id,
                    population,
                    stocks: [food, wood],
                });
            } else if let Some(rest) = line.strip_prefix("ledger ") {
                in_ledger = true;
                let parts: Vec<&str> = rest.split_whitespace().collect();
                if parts.len() != 5 {
                    return Err(SettlementError::InvalidState(
                        "ledger line must contain 5 fields".into(),
                    ));
                }
                let entry_tick = parse_u64(parts[0], "ledger tick")?;
                let settlement = parse_u32(parts[1], "ledger settlement")?;
                let resource = Resource::parse(parts[2]).ok_or_else(|| {
                    SettlementError::InvalidState("unknown ledger resource".into())
                })?;
                let kind = LedgerKind::parse(parts[3])
                    .ok_or_else(|| SettlementError::InvalidState("unknown ledger kind".into()))?;
                let amount = parse_i64(parts[4], "ledger amount")?;
                if amount <= 0 {
                    return Err(SettlementError::InvalidState(
                        "ledger amount must be positive".into(),
                    ));
                }
                if settlement >= config.settlement_count {
                    return Err(SettlementError::InvalidState(
                        "ledger references unknown settlement".into(),
                    ));
                }
                ledger.push(LedgerEntry {
                    tick: entry_tick,
                    settlement,
                    resource,
                    kind,
                    amount,
                });
            } else {
                return Err(SettlementError::InvalidState(
                    "unexpected state line".into(),
                ));
            }
        }

        if settlements.len() != config.settlement_count as usize {
            return Err(SettlementError::InvalidState(
                "settlement count does not match config".into(),
            ));
        }
        for (index, settlement) in settlements.iter().enumerate() {
            if settlement.id != index as u32 {
                return Err(SettlementError::InvalidState(
                    "settlement ids must be canonical and sequential".into(),
                ));
            }
        }

        Ok(Self {
            config,
            tick,
            settlements,
            ledger,
        })
    }
}

/// Deterministic flow log emitted by [`run_simulation`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Log {
    pub config: Config,
    pub ticks: Vec<TickRecord>,
}

impl Log {
    /// Check log invariants: valid config, contiguous ticks starting at 1, and
    /// well-formed flows for known settlements.
    pub fn validate(&self) -> Result<(), SettlementError> {
        self.config
            .validate()
            .map_err(|error| SettlementError::InvalidLog(error.to_string()))?;
        for (index, record) in self.ticks.iter().enumerate() {
            let expected = index as u64 + 1;
            if record.tick != expected {
                return Err(SettlementError::InvalidLog(format!(
                    "expected tick {expected}, found {}",
                    record.tick
                )));
            }
            for flow in &record.flows {
                if flow.settlement >= self.config.settlement_count {
                    return Err(SettlementError::InvalidLog(format!(
                        "flow references unknown settlement {}",
                        flow.settlement
                    )));
                }
                if flow.delta == 0 {
                    return Err(SettlementError::InvalidLog(
                        "zero delta flow is not canonical".into(),
                    ));
                }
                match flow.kind {
                    LedgerKind::Production if flow.delta < 0 => {
                        return Err(SettlementError::InvalidLog(
                            "production delta must be non-negative".into(),
                        ));
                    }
                    LedgerKind::Consumption if flow.delta > 0 => {
                        return Err(SettlementError::InvalidLog(
                            "consumption delta must be non-positive".into(),
                        ));
                    }
                    _ => {}
                }
            }
        }
        Ok(())
    }

    /// Serialize the log to canonical versioned text with a checksum.
    pub fn to_canonical(&self) -> String {
        let mut body = String::new();
        let _ = writeln!(body, "log v1");
        let _ = writeln!(body, "config {}", self.config.fields());
        for record in &self.ticks {
            let _ = writeln!(body, "tick {}", record.tick);
            for flow in &record.flows {
                let _ = writeln!(
                    body,
                    "flow {} {} {} {}",
                    flow.settlement,
                    flow.resource.as_str(),
                    flow.kind.as_str(),
                    flow.delta
                );
            }
        }
        append_checksum(body)
    }

    /// Parse canonical log text, verifying checksum and invariants.
    pub fn from_canonical(text: &str) -> Result<Self, SettlementError> {
        let body = verify_checksum(text, false)?;
        let mut lines = body.lines();
        let header = lines
            .next()
            .ok_or_else(|| SettlementError::InvalidLog("missing header".into()))?;
        if header != "log v1" {
            return Err(SettlementError::InvalidLog("bad header".into()));
        }
        let config_line = lines
            .next()
            .and_then(|line| line.strip_prefix("config "))
            .ok_or_else(|| SettlementError::InvalidLog("missing config line".into()))?;
        let config = Config::parse_fields(config_line)
            .map_err(|error| SettlementError::InvalidLog(error.to_string()))?;

        let mut ticks = Vec::new();
        let mut current: Option<TickRecord> = None;
        for line in lines {
            if let Some(rest) = line.strip_prefix("tick ") {
                if let Some(record) = current.take() {
                    ticks.push(record);
                }
                let tick = parse_u64(rest.trim(), "log tick")
                    .map_err(|error| SettlementError::InvalidLog(error.to_string()))?;
                current = Some(TickRecord {
                    tick,
                    flows: Vec::new(),
                });
            } else if let Some(rest) = line.strip_prefix("flow ") {
                let record = current
                    .as_mut()
                    .ok_or_else(|| SettlementError::InvalidLog("flow before first tick".into()))?;
                let parts: Vec<&str> = rest.split_whitespace().collect();
                if parts.len() != 4 {
                    return Err(SettlementError::InvalidLog(
                        "flow line must contain 4 fields".into(),
                    ));
                }
                let settlement = parse_u32(parts[0], "flow settlement")
                    .map_err(|error| SettlementError::InvalidLog(error.to_string()))?;
                let resource = Resource::parse(parts[1])
                    .ok_or_else(|| SettlementError::InvalidLog("unknown flow resource".into()))?;
                let kind = LedgerKind::parse(parts[2])
                    .ok_or_else(|| SettlementError::InvalidLog("unknown flow kind".into()))?;
                let delta = parse_i64(parts[3], "flow delta")
                    .map_err(|error| SettlementError::InvalidLog(error.to_string()))?;
                record.flows.push(Flow {
                    settlement,
                    resource,
                    kind,
                    delta,
                });
            } else {
                return Err(SettlementError::InvalidLog("unexpected log line".into()));
            }
        }
        if let Some(record) = current {
            ticks.push(record);
        }

        let log = Self { config, ticks };
        log.validate()?;
        Ok(log)
    }

    /// Re-run the deterministic policy from the logged config, requiring logged
    /// ticks to be contiguous and regenerated flows to match the recorded flows.
    pub fn replay(&self) -> Result<State, SettlementError> {
        self.validate()?;
        let mut state = State::new(self.config.clone())?;
        for record in &self.ticks {
            let generated = state.step()?;
            if generated.flows != record.flows {
                return Err(SettlementError::ReplayMismatch(format!(
                    "regenerated flows differ at tick {}",
                    record.tick
                )));
            }
        }
        Ok(state)
    }

    /// Replay the log and compare its economic summary and settlement balances
    /// with a persisted state.
    pub fn verify_against(&self, persisted: &State) -> Result<ReplayReport, SettlementError> {
        self.validate()?;
        if self.config != persisted.config {
            return Err(SettlementError::ReplayMismatch(
                "log config differs from persisted state".into(),
            ));
        }
        let replayed = self.replay()?;
        if replayed.tick != persisted.tick {
            return Err(SettlementError::ReplayMismatch(format!(
                "tick differs: replayed {}, persisted {}",
                replayed.tick, persisted.tick
            )));
        }
        let replay_summary = replayed.economic_summary();
        let persisted_summary = persisted.economic_summary();
        if replay_summary != persisted_summary {
            return Err(SettlementError::ReplayMismatch(
                "economic summary differs".into(),
            ));
        }
        if replayed.settlements != persisted.settlements {
            return Err(SettlementError::ReplayMismatch(
                "settlement balances differ".into(),
            ));
        }
        if replayed.ledger != persisted.ledger {
            return Err(SettlementError::ReplayMismatch("ledger differs".into()));
        }
        Ok(ReplayReport {
            ticks: self.ticks.len() as u64,
            settlement_count: persisted.settlements.len(),
            summary: replay_summary,
            balances_match: true,
        })
    }
}

/// Run `ticks` deterministic ticks from `config`, returning the final state and
/// the complete flow log.
pub fn run_simulation(config: Config, ticks: u64) -> Result<(State, Log), SettlementError> {
    config.validate()?;
    let mut state = State::new(config.clone())?;
    let mut records = Vec::new();
    for _ in 0..ticks {
        records.push(state.step()?);
    }
    let log = Log {
        config,
        ticks: records,
    };
    Ok((state, log))
}

fn scale_add(
    population: i64,
    rate: i64,
    bonus: i64,
    context: &'static str,
) -> Result<i64, SettlementError> {
    population
        .checked_mul(rate)
        .and_then(|value| value.checked_add(bonus))
        .ok_or(SettlementError::Overflow(context))
}

fn draw_bonus(seed: u64, settlement: u32, tick: u64, resource: Resource, variation: u64) -> u64 {
    if variation == 0 {
        return 0;
    }
    let mixed = seed
        ^ (u64::from(settlement).wrapping_mul(0x9E37_79B9_7F4A_7C15))
        ^ tick.wrapping_mul(0xBF58_476D_1CE4_E5B9)
        ^ (resource.index() as u64).wrapping_mul(0x94D0_49BB_1331_11EB);
    let mut value = mixed;
    value = value.wrapping_add(0x9E37_79B9_7F4A_7C15);
    value = (value ^ (value >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
    value = (value ^ (value >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
    value ^= value >> 31;
    value % (variation + 1)
}

fn fnv1a64(bytes: &[u8]) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for byte in bytes {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

fn append_checksum(body: String) -> String {
    let checksum = fnv1a64(body.as_bytes());
    format!("{body}checksum {checksum:016x}\n")
}

fn verify_checksum(text: &str, state: bool) -> Result<String, SettlementError> {
    let lines: Vec<&str> = text.lines().collect();
    let Some(last) = lines.last() else {
        return Err(if state {
            SettlementError::InvalidState("empty input".into())
        } else {
            SettlementError::InvalidLog("empty input".into())
        });
    };
    let checksum_text = last.strip_prefix("checksum ").ok_or_else(|| {
        if state {
            SettlementError::InvalidState("missing checksum line".into())
        } else {
            SettlementError::InvalidLog("missing checksum line".into())
        }
    })?;
    if checksum_text.len() != 16 || !checksum_text.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(if state {
            SettlementError::InvalidState("malformed checksum".into())
        } else {
            SettlementError::InvalidLog("malformed checksum".into())
        });
    }
    let expected = u64::from_str_radix(checksum_text, 16).map_err(|_| {
        if state {
            SettlementError::InvalidState("malformed checksum".into())
        } else {
            SettlementError::InvalidLog("malformed checksum".into())
        }
    })?;
    let body = if lines.len() == 1 {
        String::new()
    } else {
        format!("{}\n", lines[..lines.len() - 1].join("\n"))
    };
    if fnv1a64(body.as_bytes()) != expected {
        return Err(if state {
            SettlementError::InvalidState("checksum mismatch".into())
        } else {
            SettlementError::InvalidLog("checksum mismatch".into())
        });
    }
    Ok(body)
}

fn parse_u64(value: &str, field: &'static str) -> Result<u64, SettlementError> {
    value
        .parse::<u64>()
        .map_err(|_| SettlementError::InvalidState(format!("invalid {field}")))
}

fn parse_u32(value: &str, field: &'static str) -> Result<u32, SettlementError> {
    value
        .parse::<u32>()
        .map_err(|_| SettlementError::InvalidState(format!("invalid {field}")))
}

fn parse_i64(value: &str, field: &'static str) -> Result<i64, SettlementError> {
    value
        .parse::<i64>()
        .map_err(|_| SettlementError::InvalidState(format!("invalid {field}")))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn flow(settlement: u32, resource: Resource, kind: LedgerKind, delta: i64) -> Flow {
        Flow {
            settlement,
            resource,
            kind,
            delta,
        }
    }

    #[test]
    fn default_config_is_valid_and_invalid_configs_are_rejected() {
        Config::default().validate().unwrap();
        let config = Config {
            settlement_count: 0,
            ..Config::default()
        };
        assert!(matches!(
            State::new(config),
            Err(SettlementError::InvalidConfig(_))
        ));
        let config = Config {
            growth_period: 0,
            ..Config::default()
        };
        assert!(matches!(
            run_simulation(config, 1),
            Err(SettlementError::InvalidConfig(_))
        ));
    }

    #[test]
    fn simulation_is_deterministic_for_seed_and_ticks() {
        let config = Config::default();
        let (first_state, first_log) = run_simulation(config.clone(), 30).unwrap();
        let (second_state, second_log) = run_simulation(config.clone(), 30).unwrap();
        let (other_state, other_log) = run_simulation(
            {
                let mut other = config.clone();
                other.seed = config.seed.wrapping_add(1);
                other
            },
            30,
        )
        .unwrap();
        assert_ne!(first_state, other_state);
        assert_ne!(first_log, other_log);
        assert_eq!(first_state, second_state);
        assert_eq!(first_log, second_log);
        assert_eq!(first_state.to_canonical(), second_state.to_canonical());
        assert_eq!(first_log.to_canonical(), second_log.to_canonical());
    }

    #[test]
    fn population_grows_and_food_is_produced_and_consumed() {
        let config = Config::default();
        let starting_population = config.starting_population;
        let (state, log) = run_simulation(config, 20).unwrap();
        assert_eq!(state.tick, 20);
        assert_eq!(log.ticks.len(), 20);
        assert!(
            state
                .settlements
                .iter()
                .all(|s| s.population > starting_population)
        );
        let summary = state.economic_summary();
        assert_eq!(summary.total_population, 28);
        assert!(summary.total_production[Resource::Food.index()] > 0);
        assert!(summary.total_consumption[Resource::Food.index()] > 0);
        assert!(
            summary.total_production[Resource::Wood.index()]
                > summary.total_consumption[Resource::Wood.index()]
        );
        assert_eq!(
            summary.total_population,
            summary
                .settlements
                .iter()
                .map(|s| s.population)
                .sum::<u64>()
        );
    }

    #[test]
    fn starvation_consumes_only_available_food_and_reduces_population() {
        let config = Config {
            seed: 1,
            settlement_count: 1,
            starting_population: 4,
            max_population: 10,
            starting_food: 2,
            starting_wood: 0,
            food_yield: 0,
            wood_yield: 0,
            food_consumption: 2,
            growth_food_cost: 1,
            growth_period: 1,
            variation: 0,
        };
        let (state, _) = run_simulation(config, 3).unwrap();
        assert_eq!(state.settlements[0].stocks, [0, 0]);
        assert_eq!(state.settlements[0].population, 1);
        assert!(
            state
                .ledger
                .iter()
                .all(|entry| entry.kind != LedgerKind::Production)
        );
    }

    #[test]
    fn negative_stock_flow_batch_is_rejected_atomically() {
        let mut state = State::new(Config::default()).unwrap();
        let before = state.clone();
        let flows = [
            flow(0, Resource::Food, LedgerKind::Production, 2),
            flow(0, Resource::Food, LedgerKind::Consumption, -100),
        ];
        let error = state.apply_flows(1, &flows).unwrap_err();
        assert!(matches!(error, SettlementError::NegativeStock { .. }));
        assert_eq!(state, before);

        let error = state
            .apply_flows(1, &[flow(0, Resource::Wood, LedgerKind::Consumption, -999)])
            .unwrap_err();
        assert!(matches!(error, SettlementError::NegativeStock { .. }));
        assert_eq!(state, before);

        let error = state
            .apply_flows(1, &[flow(9, Resource::Food, LedgerKind::Production, 1)])
            .unwrap_err();
        assert_eq!(error, SettlementError::UnknownSettlement(9));
        assert_eq!(state, before);
    }

    #[test]
    fn ledger_conserves_sources_and_sinks() {
        let config = Config::default();
        let initial = State::new(config.clone()).unwrap();
        let (state, _) = run_simulation(config, 25).unwrap();
        let summary = state.economic_summary();

        for settlement in &state.settlements {
            for resource in RESOURCES {
                let index = resource.index();
                let initial_stock = initial.settlements[settlement.id as usize].stocks[index];
                let mut sources = 0_i64;
                let mut sinks = 0_i64;
                for entry in state
                    .ledger
                    .iter()
                    .filter(|e| e.settlement == settlement.id && e.resource == resource)
                {
                    match entry.kind {
                        LedgerKind::Production => sources += entry.amount,
                        LedgerKind::Consumption => sinks += entry.amount,
                    }
                }
                assert_eq!(initial_stock + sources - sinks, settlement.stocks[index]);
                let settlement_summary = &summary.settlements[settlement.id as usize];
                assert_eq!(settlement_summary.production[index], sources);
                assert_eq!(settlement_summary.consumption[index], sinks);
            }
        }

        for resource in RESOURCES {
            let index = resource.index();
            assert_eq!(
                summary.total_stocks[index],
                summary
                    .settlements
                    .iter()
                    .map(|s| s.stocks[index])
                    .sum::<i64>()
            );
            assert_eq!(
                summary.total_production[index],
                summary
                    .settlements
                    .iter()
                    .map(|s| s.production[index])
                    .sum::<i64>()
            );
            assert_eq!(
                summary.total_consumption[index],
                summary
                    .settlements
                    .iter()
                    .map(|s| s.consumption[index])
                    .sum::<i64>()
            );
        }
    }

    #[test]
    fn replay_matches_summary_and_balances_and_detects_divergence() {
        let (state, log) = run_simulation(Config::default(), 25).unwrap();
        let replayed = log.replay().unwrap();
        assert_eq!(replayed, state);
        let report = log.verify_against(&state).unwrap();
        assert_eq!(report.ticks, 25);
        assert!(report.balances_match);
        assert_eq!(report.summary, state.economic_summary());

        let mut tampered_state = state.clone();
        tampered_state.settlements[0].stocks[0] += 1;
        assert!(matches!(
            log.verify_against(&tampered_state),
            Err(SettlementError::ReplayMismatch(_))
        ));

        let mut tampered_log = log.clone();
        tampered_log.ticks[0].flows[0].delta += 1;
        assert!(matches!(
            tampered_log.replay(),
            Err(SettlementError::ReplayMismatch(_))
        ));
    }

    #[test]
    fn canonical_state_and_log_roundtrip_is_stable() {
        let (state, log) = run_simulation(Config::default(), 10).unwrap();
        let state_text = state.to_canonical();
        let parsed_state = State::from_canonical(&state_text).unwrap();
        assert_eq!(parsed_state, state);
        assert_eq!(parsed_state.to_canonical(), state_text);

        let log_text = log.to_canonical();
        let parsed_log = Log::from_canonical(&log_text).unwrap();
        assert_eq!(parsed_log, log);
        assert_eq!(parsed_log.to_canonical(), log_text);

        let mut changed = state.clone();
        changed.tick += 1;
        assert_ne!(changed.to_canonical(), state_text);
        assert!(matches!(
            State::from_canonical(&state_text.replace("tick 10", "tick 11")),
            Err(SettlementError::InvalidState(_))
        ));
    }

    #[test]
    fn invalid_logs_are_rejected() {
        let (_, log) = run_simulation(Config::default(), 3).unwrap();
        let text = log.to_canonical();

        let bad_checksum = text.replace("checksum ", "checksum 0");
        assert!(matches!(
            Log::from_canonical(&bad_checksum),
            Err(SettlementError::InvalidLog(_))
        ));

        let truncated = &text[..text.len() / 2];
        assert!(matches!(
            Log::from_canonical(truncated),
            Err(SettlementError::InvalidLog(_))
        ));

        let mut gap = log.clone();
        gap.ticks[1].tick = 9;
        let gap_text = gap.to_canonical();
        assert!(matches!(
            Log::from_canonical(&gap_text),
            Err(SettlementError::InvalidLog(_))
        ));
        assert!(matches!(
            gap.validate(),
            Err(SettlementError::InvalidLog(_))
        ));

        let malformed_body = format!(
            "log v1\nconfig {}\ntick 1\nflow 0 food production 0\n",
            log.config.fields()
        );
        let malformed = append_checksum(malformed_body);
        assert!(matches!(
            Log::from_canonical(&malformed),
            Err(SettlementError::InvalidLog(_))
        ));
    }
}
