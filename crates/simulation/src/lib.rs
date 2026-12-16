//! Deterministic, dependency-free simulation engine with a verifiable replay log.
//!
//! The engine advances in integer ticks. Commands scheduled for a tick are sorted
//! stably by `(tick, actor)`, applied before that tick's resource production, and
//! recorded in the log. Any error leaves the engine state, pending queue, and log
//! untouched.

use std::fmt;

/// Maximum number of workers allowed in a simulation.
pub const MAX_WORKERS: u32 = 1024;
/// Maximum number of pending commands accepted by `Engine::submit`.
pub const MAX_PENDING: usize = 4096;
/// Cost in food to train one new worker.
pub const TRAIN_WORKER_FOOD_COST: i64 = 10;

/// Engine configuration. Part of the log and therefore of the replay hash.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    pub seed: u64,
    pub starting_food: i64,
    pub starting_wood: i64,
    pub starting_workers: u32,
}

/// Worker job assignment.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Job {
    Idle,
    Gatherer,
    Lumberjack,
}

impl Job {
    fn as_str(self) -> &'static str {
        match self {
            Job::Idle => "idle",
            Job::Gatherer => "gatherer",
            Job::Lumberjack => "lumberjack",
        }
    }

    fn parse(s: &str) -> Option<Self> {
        match s {
            "idle" => Some(Job::Idle),
            "gatherer" => Some(Job::Gatherer),
            "lumberjack" => Some(Job::Lumberjack),
            _ => None,
        }
    }
}

/// A command action. Actions carry no wall-clock or randomness.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    SetJob { worker: u32, job: Job },
    TrainWorker,
}

/// An externally submitted command.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Command {
    pub tick: u64,
    pub actor: u64,
    pub action: Action,
}

/// Observable simulation state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct State {
    pub tick: u64,
    pub food: i64,
    pub wood: i64,
    pub jobs: Vec<Job>,
}

/// All errors returned by the simulation. Every error is non-mutating.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SimError {
    InvalidConfig(&'static str),
    InvalidTick {
        command_tick: u64,
        current_tick: u64,
    },
    InvalidActor,
    InvalidWorker {
        worker: u32,
        workers: u32,
    },
    InsufficientFood {
        needed: i64,
        available: i64,
    },
    Overflow(&'static str),
    QueueFull,
    InvalidLog(String),
    ReplayMismatch {
        tick: u64,
        expected: String,
        actual: String,
    },
    LogHashMismatch {
        expected: String,
        actual: String,
    },
}

impl fmt::Display for SimError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            SimError::InvalidConfig(msg) => write!(f, "invalid config: {msg}"),
            SimError::InvalidTick {
                command_tick,
                current_tick,
            } => {
                write!(
                    f,
                    "invalid tick {command_tick} (current tick is {current_tick})"
                )
            }
            SimError::InvalidActor => write!(f, "actor must be non-zero"),
            SimError::InvalidWorker { worker, workers } => {
                write!(f, "invalid worker {worker} (have {workers})")
            }
            SimError::InsufficientFood { needed, available } => {
                write!(f, "insufficient food: need {needed}, have {available}")
            }
            SimError::Overflow(what) => write!(f, "numeric overflow while updating {what}"),
            SimError::QueueFull => write!(f, "pending command queue is full"),
            SimError::InvalidLog(msg) => write!(f, "invalid log: {msg}"),
            SimError::ReplayMismatch {
                tick,
                expected,
                actual,
            } => {
                write!(
                    f,
                    "replay mismatch at tick {tick}: expected {expected}, got {actual}"
                )
            }
            SimError::LogHashMismatch { expected, actual } => {
                write!(f, "log hash mismatch: expected {expected}, got {actual}")
            }
        }
    }
}

impl std::error::Error for SimError {}

/// One applied command as stored in the log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct LoggedCommand {
    pub tick: u64,
    pub actor: u64,
    pub action: Action,
}

impl LoggedCommand {
    fn write_canonical(&self, out: &mut String) {
        match self.action {
            Action::SetJob { worker, job } => {
                out.push_str(&format!(
                    "cmd tick={} actor={} set_job {} {}\n",
                    self.tick,
                    self.actor,
                    worker,
                    job.as_str()
                ));
            }
            Action::TrainWorker => {
                out.push_str(&format!(
                    "cmd tick={} actor={} train_worker\n",
                    self.tick, self.actor
                ));
            }
        }
    }
}

/// Log entry for one completed tick.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TickLog {
    pub tick: u64,
    pub commands: Vec<LoggedCommand>,
    pub state_hash: String,
}

/// Complete serializable simulation log.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Log {
    pub config: Config,
    pub ticks: Vec<TickLog>,
    pub root_hash: String,
}

fn log_prefix(config: &Config) -> String {
    format!(
        "simulation-log v1\nconfig seed={} food={} wood={} workers={}\n",
        config.seed, config.starting_food, config.starting_wood, config.starting_workers
    )
}

fn tick_entry_text(entry: &TickLog) -> String {
    let mut out = format!("tick {} hash={}\n", entry.tick, entry.state_hash);
    for cmd in &entry.commands {
        cmd.write_canonical(&mut out);
    }
    out
}

impl Log {
    fn body(&self) -> String {
        let mut out = log_prefix(&self.config);
        for entry in &self.ticks {
            out.push_str(&tick_entry_text(entry));
        }
        out
    }

    fn compute_root(&self) -> String {
        hex_hash(fnv1a64(self.body().as_bytes()))
    }

    /// Canonical text serialization.
    pub fn to_text(&self) -> String {
        let mut out = self.body();
        out.push_str(&format!("hash {}\n", self.root_hash));
        out
    }

    /// Parse canonical text serialization and validate its self-hash.
    pub fn from_text(text: &str) -> Result<Self, SimError> {
        let mut lines = text.lines();
        let header = lines
            .next()
            .ok_or_else(|| SimError::InvalidLog("empty log".into()))?;
        if header != "simulation-log v1" {
            return Err(SimError::InvalidLog("bad header".into()));
        }

        let config_line = lines
            .next()
            .ok_or_else(|| SimError::InvalidLog("missing config".into()))?;
        let parts: Vec<&str> = config_line.split_whitespace().collect();
        if parts.len() != 5 || parts[0] != "config" {
            return Err(SimError::InvalidLog("bad config line".into()));
        }
        let config = Config {
            seed: parse_kv_u64(parts[1], "seed")?,
            starting_food: parse_kv_i64(parts[2], "food")?,
            starting_wood: parse_kv_i64(parts[3], "wood")?,
            starting_workers: parse_kv_u32(parts[4], "workers")?,
        };
        validate_config(&config)?;

        let mut ticks: Vec<TickLog> = Vec::new();
        let mut root_line: Option<String> = None;
        for line in lines {
            if root_line.is_some() {
                return Err(SimError::InvalidLog("content after hash".into()));
            }
            if line.is_empty() {
                return Err(SimError::InvalidLog("unexpected blank line".into()));
            }
            if let Some(rest) = line.strip_prefix("tick ") {
                let fields: Vec<&str> = rest.split_whitespace().collect();
                if fields.len() != 2 {
                    return Err(SimError::InvalidLog("bad tick line".into()));
                }
                let tick = fields[0]
                    .parse::<u64>()
                    .map_err(|_| SimError::InvalidLog("bad tick number".into()))?;
                let hash = fields[1]
                    .strip_prefix("hash=")
                    .ok_or_else(|| SimError::InvalidLog("missing tick hash".into()))?;
                if hash.len() != 16 || !hash.bytes().all(|b| b.is_ascii_hexdigit()) {
                    return Err(SimError::InvalidLog("bad tick hash".into()));
                }
                ticks.push(TickLog {
                    tick,
                    commands: Vec::new(),
                    state_hash: hash.to_ascii_lowercase(),
                });
            } else if let Some(rest) = line.strip_prefix("cmd ") {
                let entry = ticks
                    .last_mut()
                    .ok_or_else(|| SimError::InvalidLog("cmd before tick".into()))?;
                entry.commands.push(parse_cmd_line(rest)?);
            } else if let Some(rest) = line.strip_prefix("hash ") {
                if rest.len() != 16 || !rest.bytes().all(|b| b.is_ascii_hexdigit()) {
                    return Err(SimError::InvalidLog("bad root hash".into()));
                }
                root_line = Some(rest.to_ascii_lowercase());
            } else {
                return Err(SimError::InvalidLog("unknown line".into()));
            }
        }

        let root_hash =
            root_line.ok_or_else(|| SimError::InvalidLog("missing hash line".into()))?;
        let log = Log {
            config,
            ticks,
            root_hash,
        };
        let computed = log.compute_root();
        if computed != log.root_hash {
            return Err(SimError::LogHashMismatch {
                expected: log.root_hash,
                actual: computed,
            });
        }
        Ok(log)
    }
}

fn parse_cmd_line(rest: &str) -> Result<LoggedCommand, SimError> {
    let parts: Vec<&str> = rest.split_whitespace().collect();
    let mut tick = None;
    let mut actor = None;
    let mut idx = 0;
    while idx < parts.len() {
        let part = parts[idx];
        if let Some(v) = part.strip_prefix("tick=") {
            tick = Some(
                v.parse::<u64>()
                    .map_err(|_| SimError::InvalidLog("bad cmd tick".into()))?,
            );
            idx += 1;
        } else if let Some(v) = part.strip_prefix("actor=") {
            actor = Some(
                v.parse::<u64>()
                    .map_err(|_| SimError::InvalidLog("bad cmd actor".into()))?,
            );
            idx += 1;
        } else {
            break;
        }
    }
    let tick = tick.ok_or_else(|| SimError::InvalidLog("cmd missing tick".into()))?;
    let actor = actor.ok_or_else(|| SimError::InvalidLog("cmd missing actor".into()))?;
    if actor == 0 {
        return Err(SimError::InvalidLog("cmd actor must be non-zero".into()));
    }
    let action = match parts.get(idx).copied() {
        Some("set_job") => {
            if parts.len() != idx + 3 {
                return Err(SimError::InvalidLog("bad set_job".into()));
            }
            let worker = parts[idx + 1]
                .parse::<u32>()
                .map_err(|_| SimError::InvalidLog("bad worker".into()))?;
            let job =
                Job::parse(parts[idx + 2]).ok_or_else(|| SimError::InvalidLog("bad job".into()))?;
            Action::SetJob { worker, job }
        }
        Some("train_worker") => {
            if parts.len() != idx + 1 {
                return Err(SimError::InvalidLog("bad train_worker".into()));
            }
            Action::TrainWorker
        }
        _ => return Err(SimError::InvalidLog("bad cmd action".into())),
    };
    Ok(LoggedCommand {
        tick,
        actor,
        action,
    })
}

fn parse_kv<'a>(part: &'a str, key: &str) -> Result<&'a str, SimError> {
    let (k, v) = part
        .split_once('=')
        .ok_or_else(|| SimError::InvalidLog(format!("bad {key} field")))?;
    if k != key {
        return Err(SimError::InvalidLog(format!("expected {key}")));
    }
    Ok(v)
}

fn parse_kv_u64(part: &str, key: &str) -> Result<u64, SimError> {
    parse_kv(part, key)?
        .parse::<u64>()
        .map_err(|_| SimError::InvalidLog(format!("bad {key} number")))
}

fn parse_kv_i64(part: &str, key: &str) -> Result<i64, SimError> {
    parse_kv(part, key)?
        .parse::<i64>()
        .map_err(|_| SimError::InvalidLog(format!("bad {key} number")))
}

fn parse_kv_u32(part: &str, key: &str) -> Result<u32, SimError> {
    parse_kv(part, key)?
        .parse::<u32>()
        .map_err(|_| SimError::InvalidLog(format!("bad {key} number")))
}

fn validate_config(config: &Config) -> Result<(), SimError> {
    if config.starting_food < 0 {
        return Err(SimError::InvalidConfig(
            "starting_food must be non-negative",
        ));
    }
    if config.starting_wood < 0 {
        return Err(SimError::InvalidConfig(
            "starting_wood must be non-negative",
        ));
    }
    if config.starting_workers > MAX_WORKERS {
        return Err(SimError::InvalidConfig(
            "starting_workers exceeds MAX_WORKERS",
        ));
    }
    Ok(())
}

/// FNV-1a 64-bit hash. Stable across platforms, Rust versions, and runs.
pub fn fnv1a64(bytes: &[u8]) -> u64 {
    fnv_update(0xcbf29ce484222325, bytes)
}

fn fnv_update(mut hash: u64, bytes: &[u8]) -> u64 {
    for &byte in bytes {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x100000001b3);
    }
    hash
}

fn hex_hash(hash: u64) -> String {
    format!("{hash:016x}")
}

fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e3779b97f4a7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
    x ^ (x >> 31)
}

/// Deterministic production jitter for one worker in one tick (1..=2 units).
fn production_amount(seed: u64, tick: u64, worker: u32) -> i64 {
    let mixed = seed
        ^ tick.wrapping_mul(0x9e3779b97f4a7c15)
        ^ u64::from(worker).wrapping_mul(0xd1b54a32d192ed03);
    1 + (splitmix64(mixed) % 2) as i64
}

fn state_hash(state: &State) -> String {
    let mut canonical = format!(
        "state tick={} food={} wood={} jobs=",
        state.tick, state.food, state.wood
    );
    for (i, job) in state.jobs.iter().enumerate() {
        canonical.push_str(&format!("{i}:{};", job.as_str()));
    }
    hex_hash(fnv1a64(canonical.as_bytes()))
}

/// Result of one `step` call.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TickReport {
    pub tick: u64,
    pub applied_commands: usize,
    pub state_hash: String,
}

/// Deterministic simulation engine.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Engine {
    config: Config,
    state: State,
    pending: Vec<Command>,
    log: Log,
    /// Incremental FNV-1a state over the canonical log body.
    root_state: u64,
}

impl Engine {
    /// Create a new engine at tick 0 with an empty log.
    pub fn new(config: Config) -> Result<Self, SimError> {
        validate_config(&config)?;
        let state = State {
            tick: 0,
            food: config.starting_food,
            wood: config.starting_wood,
            jobs: vec![Job::Idle; config.starting_workers as usize],
        };
        let root_state = fnv1a64(log_prefix(&config).as_bytes());
        let log = Log {
            config: config.clone(),
            ticks: Vec::new(),
            root_hash: hex_hash(root_state),
        };
        Ok(Self {
            config,
            state,
            pending: Vec::new(),
            log,
            root_state,
        })
    }

    pub fn config(&self) -> &Config {
        &self.config
    }

    pub fn state(&self) -> &State {
        &self.state
    }

    pub fn log(&self) -> &Log {
        &self.log
    }

    pub fn pending_len(&self) -> usize {
        self.pending.len()
    }

    /// Recover from a rejected batch without losing commands for future ticks.
    pub fn take_due(&mut self) -> Vec<Command> {
        let (due, future) = std::mem::take(&mut self.pending)
            .into_iter()
            .partition(|cmd| cmd.tick == self.state.tick);
        self.pending = future;
        due
    }

    /// Submit a command for execution at `command.tick`.
    ///
    /// Validates structural input only; execution-time errors (worker bounds,
    /// food) are reported by `step` atomically.
    pub fn submit(&mut self, command: Command) -> Result<(), SimError> {
        if command.actor == 0 {
            return Err(SimError::InvalidActor);
        }
        if command.tick < self.state.tick {
            return Err(SimError::InvalidTick {
                command_tick: command.tick,
                current_tick: self.state.tick,
            });
        }
        if self.pending.len() >= MAX_PENDING {
            return Err(SimError::QueueFull);
        }
        self.pending.push(command);
        Ok(())
    }

    /// Advance one integer tick.
    ///
    /// Commands due at the current tick are sorted stably by `(tick, actor)`
    /// (the pending order breaks ties), applied in that order, then production
    /// runs. On any error the state, pending queue, and log are unchanged.
    pub fn step(&mut self) -> Result<TickReport, SimError> {
        let current_tick = self.state.tick;
        if current_tick == u64::MAX {
            return Err(SimError::Overflow("tick"));
        }

        let mut due = Vec::new();
        let mut remaining = Vec::with_capacity(self.pending.len());
        for &cmd in &self.pending {
            if cmd.tick == current_tick {
                due.push(cmd);
            } else {
                remaining.push(cmd);
            }
        }
        // Stable sort: equal (tick, actor) keep submission order.
        due.sort_by_key(|cmd| (cmd.tick, cmd.actor));

        let mut next_state = self.state.clone();
        let mut applied = Vec::with_capacity(due.len());
        for cmd in &due {
            apply_command(&mut next_state, cmd)?;
            applied.push(LoggedCommand {
                tick: cmd.tick,
                actor: cmd.actor,
                action: cmd.action,
            });
        }
        run_production(&mut next_state, self.config.seed, current_tick)?;

        next_state.tick = current_tick + 1;
        let hash = state_hash(&next_state);
        let entry = TickLog {
            tick: current_tick,
            commands: applied,
            state_hash: hash.clone(),
        };
        let entry_text = tick_entry_text(&entry);
        let next_root_state = fnv_update(self.root_state, entry_text.as_bytes());

        self.state = next_state;
        self.pending = remaining;
        self.log.ticks.push(entry);
        self.log.root_hash = hex_hash(next_root_state);
        self.root_state = next_root_state;
        Ok(TickReport {
            tick: current_tick,
            applied_commands: due.len(),
            state_hash: hash,
        })
    }

    /// Run `ticks` consecutive steps and return the final state hash.
    pub fn run(&mut self, ticks: u64) -> Result<String, SimError> {
        let mut hash = state_hash(&self.state);
        for _ in 0..ticks {
            hash = self.step()?.state_hash;
        }
        Ok(hash)
    }
}

fn checked_add_i64(value: i64, delta: i64, what: &'static str) -> Result<i64, SimError> {
    value.checked_add(delta).ok_or(SimError::Overflow(what))
}

fn apply_command(state: &mut State, cmd: &Command) -> Result<(), SimError> {
    // Validate and compute before mutating so a failure cannot partially apply.
    match cmd.action {
        Action::SetJob { worker, job } => {
            let workers = state.jobs.len() as u32;
            let index = worker as usize;
            if worker >= workers {
                return Err(SimError::InvalidWorker { worker, workers });
            }
            state.jobs[index] = job;
        }
        Action::TrainWorker => {
            let workers = state.jobs.len() as u32;
            if workers >= MAX_WORKERS {
                return Err(SimError::InvalidConfig("worker limit reached"));
            }
            if state.food < TRAIN_WORKER_FOOD_COST {
                return Err(SimError::InsufficientFood {
                    needed: TRAIN_WORKER_FOOD_COST,
                    available: state.food,
                });
            }
            state.food -= TRAIN_WORKER_FOOD_COST;
            state.jobs.push(Job::Idle);
        }
    }
    Ok(())
}

fn run_production(state: &mut State, seed: u64, tick: u64) -> Result<(), SimError> {
    let mut food_delta: i64 = 0;
    let mut wood_delta: i64 = 0;
    for (worker, job) in state.jobs.iter().enumerate() {
        let amount = production_amount(seed, tick, worker as u32);
        match job {
            Job::Idle => {}
            Job::Gatherer => {
                food_delta = food_delta
                    .checked_add(amount)
                    .ok_or(SimError::Overflow("food"))?
            }
            Job::Lumberjack => {
                wood_delta = wood_delta
                    .checked_add(amount)
                    .ok_or(SimError::Overflow("wood"))?
            }
        }
    }
    state.food = checked_add_i64(state.food, food_delta, "food")?;
    state.wood = checked_add_i64(state.wood, wood_delta, "wood")?;
    Ok(())
}

/// Result of a successful replay.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplayReport {
    pub ticks: usize,
    pub root_hash: String,
    pub final_state: State,
}

/// Rebuild the simulation from a log and verify every per-tick hash and the root hash.
pub fn replay(log: &Log) -> Result<ReplayReport, SimError> {
    for (expected_tick, entry) in (0u64..).zip(&log.ticks) {
        if entry.tick != expected_tick {
            return Err(SimError::ReplayMismatch {
                tick: expected_tick,
                expected: format!("tick {expected_tick}"),
                actual: format!("tick {}", entry.tick),
            });
        }
    }
    let mut engine = Engine::new(log.config.clone())?;
    for entry in &log.ticks {
        for cmd in &entry.commands {
            if cmd.tick != entry.tick {
                return Err(SimError::ReplayMismatch {
                    tick: entry.tick,
                    expected: format!("command tick {}", entry.tick),
                    actual: format!("command tick {}", cmd.tick),
                });
            }
            engine.submit(Command {
                tick: cmd.tick,
                actor: cmd.actor,
                action: cmd.action,
            })?;
        }
        let report = engine.step()?;
        if report.state_hash != entry.state_hash {
            return Err(SimError::ReplayMismatch {
                tick: entry.tick,
                expected: entry.state_hash.clone(),
                actual: report.state_hash,
            });
        }
    }
    let actual_root = engine.log().root_hash.clone();
    if actual_root != log.root_hash {
        return Err(SimError::LogHashMismatch {
            expected: log.root_hash.clone(),
            actual: actual_root,
        });
    }
    Ok(ReplayReport {
        ticks: log.ticks.len(),
        root_hash: actual_root,
        final_state: engine.state().clone(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base_config() -> Config {
        Config {
            seed: 42,
            starting_food: 20,
            starting_wood: 0,
            starting_workers: 2,
        }
    }

    #[test]
    fn production_and_job_assignment_work() {
        let mut engine = Engine::new(base_config()).unwrap();
        engine
            .submit(Command {
                tick: 0,
                actor: 1,
                action: Action::SetJob {
                    worker: 0,
                    job: Job::Gatherer,
                },
            })
            .unwrap();
        engine
            .submit(Command {
                tick: 0,
                actor: 2,
                action: Action::SetJob {
                    worker: 1,
                    job: Job::Lumberjack,
                },
            })
            .unwrap();
        let report = engine.step().unwrap();
        assert_eq!(report.tick, 0);
        assert_eq!(report.applied_commands, 2);
        assert_eq!(engine.state().tick, 1);
        assert!(engine.state().food > 20);
        assert!(engine.state().wood > 0);
        assert_eq!(engine.state().jobs, vec![Job::Gatherer, Job::Lumberjack]);
    }

    #[test]
    fn commands_are_ordered_stably_by_actor() {
        // Same actor submits two conflicting assignments; stable sort keeps the
        // second (later submitted) command last, so it wins for the worker.
        let mut engine = Engine::new(base_config()).unwrap();
        for job in [Job::Gatherer, Job::Lumberjack] {
            engine
                .submit(Command {
                    tick: 0,
                    actor: 1,
                    action: Action::SetJob { worker: 0, job },
                })
                .unwrap();
        }
        engine.step().unwrap();
        assert_eq!(engine.state().jobs[0], Job::Lumberjack);
        let logged = &engine.log().ticks[0].commands;
        let actors: Vec<u64> = logged.iter().map(|c| c.actor).collect();
        assert_eq!(actors, vec![1, 1]);
        assert_eq!(
            logged[0].action,
            Action::SetJob {
                worker: 0,
                job: Job::Gatherer
            }
        );
        assert_eq!(
            logged[1].action,
            Action::SetJob {
                worker: 0,
                job: Job::Lumberjack
            }
        );

        // Different actors are ordered by actor id regardless of submission order.
        let mut engine = Engine::new(base_config()).unwrap();
        engine
            .submit(Command {
                tick: 0,
                actor: 2,
                action: Action::SetJob {
                    worker: 0,
                    job: Job::Idle,
                },
            })
            .unwrap();
        engine
            .submit(Command {
                tick: 0,
                actor: 1,
                action: Action::SetJob {
                    worker: 0,
                    job: Job::Gatherer,
                },
            })
            .unwrap();
        engine.step().unwrap();
        assert_eq!(engine.state().jobs[0], Job::Idle);
        let actors: Vec<u64> = engine.log().ticks[0]
            .commands
            .iter()
            .map(|c| c.actor)
            .collect();
        assert_eq!(actors, vec![1, 2]);
    }

    #[test]
    fn deterministic_across_runs_and_seeds_differ() {
        fn run_seed(seed: u64) -> (String, State) {
            let mut engine = Engine::new(Config {
                seed,
                ..base_config()
            })
            .unwrap();
            engine
                .submit(Command {
                    tick: 0,
                    actor: 1,
                    action: Action::SetJob {
                        worker: 0,
                        job: Job::Gatherer,
                    },
                })
                .unwrap();
            engine
                .submit(Command {
                    tick: 1,
                    actor: 1,
                    action: Action::SetJob {
                        worker: 1,
                        job: Job::Lumberjack,
                    },
                })
                .unwrap();
            engine.run(25).unwrap();
            (engine.log().root_hash.clone(), engine.state().clone())
        }
        let a = run_seed(42);
        let b = run_seed(42);
        assert_eq!(a, b);
        assert_ne!(a.1, run_seed(43).1);
    }

    #[test]
    fn replay_twice_matches_and_detects_tampering() {
        let mut engine = Engine::new(base_config()).unwrap();
        engine
            .submit(Command {
                tick: 0,
                actor: 1,
                action: Action::SetJob {
                    worker: 0,
                    job: Job::Gatherer,
                },
            })
            .unwrap();
        engine
            .submit(Command {
                tick: 2,
                actor: 2,
                action: Action::TrainWorker,
            })
            .unwrap();
        engine
            .submit(Command {
                tick: 3,
                actor: 3,
                action: Action::SetJob {
                    worker: 2,
                    job: Job::Lumberjack,
                },
            })
            .unwrap();
        engine.run(6).unwrap();

        let text = engine.log().to_text();
        let parsed = Log::from_text(&text).unwrap();
        assert_eq!(parsed, *engine.log());

        let first = replay(&parsed).unwrap();
        let second = replay(&parsed).unwrap();
        assert_eq!(first, second);
        assert_eq!(first.final_state.tick, 6);
        assert_eq!(first.root_hash, parsed.root_hash);

        // Tamper with a state hash: parsing succeeds only if root matches, so
        // both corruption routes are detected.
        let tampered_text = text.replacen("hash=", "hash=0", 1);
        assert!(Log::from_text(&tampered_text).is_err());

        let mut tampered = parsed.clone();
        tampered.ticks[0].state_hash = "0000000000000000".into();
        let err = replay(&tampered).unwrap_err();
        assert!(matches!(err, SimError::ReplayMismatch { .. }));
    }

    #[test]
    fn invalid_inputs_do_not_corrupt_state() {
        let mut engine = Engine::new(base_config()).unwrap();
        engine
            .submit(Command {
                tick: 0,
                actor: 1,
                action: Action::SetJob {
                    worker: 0,
                    job: Job::Gatherer,
                },
            })
            .unwrap();
        engine.step().unwrap();
        let before = engine.clone();

        // submit rejections
        assert_eq!(
            engine.submit(Command {
                tick: 0,
                actor: 1,
                action: Action::TrainWorker
            }),
            Err(SimError::InvalidTick {
                command_tick: 0,
                current_tick: 1
            })
        );
        assert_eq!(
            engine.submit(Command {
                tick: 1,
                actor: 0,
                action: Action::TrainWorker
            }),
            Err(SimError::InvalidActor)
        );
        assert_eq!(engine, before);

        // execution-time error: invalid worker in future command is atomic
        engine
            .submit(Command {
                tick: 1,
                actor: 1,
                action: Action::SetJob {
                    worker: 9,
                    job: Job::Gatherer,
                },
            })
            .unwrap();
        let before_pending = engine.clone();
        let err = engine.step().unwrap_err();
        assert_eq!(
            err,
            SimError::InvalidWorker {
                worker: 9,
                workers: 2
            }
        );
        assert_eq!(engine, before_pending);
        assert_eq!(engine.take_due().len(), 1);
        assert_eq!(engine, before);
        let committed = engine.step().unwrap();
        assert_eq!(committed.state_hash, engine.run(0).unwrap());

        // insufficient food is also atomic
        let mut engine = Engine::new(Config {
            starting_food: 5,
            ..base_config()
        })
        .unwrap();
        engine
            .submit(Command {
                tick: 0,
                actor: 1,
                action: Action::TrainWorker,
            })
            .unwrap();
        let before = engine.clone();
        assert_eq!(
            engine.step().unwrap_err(),
            SimError::InsufficientFood {
                needed: TRAIN_WORKER_FOOD_COST,
                available: 5
            }
        );
        assert_eq!(engine, before);
    }

    #[test]
    fn invalid_configs_and_logs_are_rejected() {
        assert!(
            Engine::new(Config {
                starting_food: -1,
                ..base_config()
            })
            .is_err()
        );
        assert!(
            Engine::new(Config {
                starting_wood: -1,
                ..base_config()
            })
            .is_err()
        );
        assert!(
            Engine::new(Config {
                starting_workers: MAX_WORKERS + 1,
                ..base_config()
            })
            .is_err()
        );
        assert!(Log::from_text("").is_err());
        assert!(Log::from_text("simulation-log v1\n").is_err());
        assert!(Log::from_text("garbage\n").is_err());
    }

    #[test]
    fn queue_full_is_non_mutating() {
        let mut engine = Engine::new(base_config()).unwrap();
        for _ in 0..MAX_PENDING {
            engine
                .submit(Command {
                    tick: 1,
                    actor: 1,
                    action: Action::TrainWorker,
                })
                .unwrap();
        }
        let before = engine.clone();
        assert_eq!(
            engine.submit(Command {
                tick: 1,
                actor: 0xdead,
                action: Action::TrainWorker
            }),
            Err(SimError::QueueFull)
        );
        assert_eq!(engine, before);
    }
}
