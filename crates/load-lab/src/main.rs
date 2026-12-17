mod metrics;
mod scenario;

use std::future::Future;
use std::future::poll_fn;
use std::process;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU8, AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::metrics::{
    MetricsServer, MetricsStore, ResourceSampler, ResourceSnapshot, StrategyMetrics,
};
use crate::scenario::{ScenarioSize, SeededSchedule};
use kyber_client::{LiveClient, LiveSubscription, Snapshot, SubscriptionOptions};
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio::time::timeout;
use tokio_postgres::{AsyncMessage, Client, NoTls, Statement};

const DEFAULT_URL: &str = "postgres://postgres:local-demo@127.0.0.1:55481/lab";
const WORKLOAD_VERSION: &str = "single-row-fixed-rate-v1";
const DEFAULT_WARMUP: u64 = 5;
const DEFAULT_UPDATES: u64 = 40;
const DEFAULT_INTERVAL_MS: u64 = 25;
const DEFAULT_POLL_INTERVAL_MS: u64 = 10;
const DEFAULT_TIMEOUT_MS: u64 = 2_000;
const DEFAULT_SEED: u64 = 1;
const DEFAULT_MAX_DURATION_MS: u64 = 30_000;
const DEFAULT_MAX_ERRORS: u64 = 1;
const DEFAULT_MAX_DIVERGENCES: u64 = 1;
const DEFAULT_MAX_BACKLOG: u64 = 1_000;
const WAIT_SLICE: Duration = Duration::from_millis(50);

#[derive(Clone, Debug)]
struct Config {
    url: String,
    warmup: u64,
    updates: u64,
    interval_ms: u64,
    poll_interval_ms: u64,
    timeout_ms: u64,
    scenario: Option<ScenarioSize>,
    seed: u64,
    allow_heavy: bool,
    max_duration_ms: u64,
    max_errors: u64,
    max_divergences: u64,
    max_backlog: u64,
    metrics_addr: Option<String>,
    metrics_out: Option<String>,
}

impl Config {
    fn parse() -> Result<Self, String> {
        let mut url: Option<String> = None;
        let mut warmup: Option<u64> = None;
        let mut updates: Option<u64> = None;
        let mut interval_ms: Option<u64> = None;
        let mut poll_interval_ms: Option<u64> = None;
        let mut timeout_ms: Option<u64> = None;
        let mut scenario: Option<ScenarioSize> = None;
        let mut seed: Option<u64> = None;
        let mut allow_heavy = false;
        let mut max_duration_ms: Option<u64> = None;
        let mut max_errors: Option<u64> = None;
        let mut max_divergences: Option<u64> = None;
        let mut max_backlog: Option<u64> = None;
        let mut metrics_addr: Option<String> = None;
        let mut metrics_out: Option<String> = None;

        let mut args = std::env::args().skip(1);
        while let Some(arg) = args.next() {
            match arg.as_str() {
                "-h" | "--help" => {
                    print_help();
                    process::exit(0);
                }
                "--url" => url = Some(next_value(&mut args, &arg)?),
                "--warmup" => warmup = Some(parse_number(&mut args, &arg)?),
                "--updates" => updates = Some(parse_number(&mut args, &arg)?),
                "--interval-ms" => interval_ms = Some(parse_number(&mut args, &arg)?),
                "--poll-interval-ms" => poll_interval_ms = Some(parse_number(&mut args, &arg)?),
                "--timeout-ms" => timeout_ms = Some(parse_number(&mut args, &arg)?),
                "--scenario" => {
                    let value = next_value(&mut args, &arg)?;
                    scenario = Some(ScenarioSize::parse(&value)?);
                }
                "--seed" => seed = Some(parse_number(&mut args, &arg)?),
                "--allow-heavy" => allow_heavy = true,
                "--max-duration-ms" => max_duration_ms = Some(parse_number(&mut args, &arg)?),
                "--max-errors" => max_errors = Some(parse_number(&mut args, &arg)?),
                "--max-divergences" => max_divergences = Some(parse_number(&mut args, &arg)?),
                "--max-backlog" => max_backlog = Some(parse_number(&mut args, &arg)?),
                "--metrics-addr" => metrics_addr = Some(next_value(&mut args, &arg)?),
                "--metrics-out" => metrics_out = Some(next_value(&mut args, &arg)?),
                other => return Err(format!("unknown argument: {other}")),
            }
        }

        let mut config = Self {
            url: DEFAULT_URL.to_string(),
            warmup: DEFAULT_WARMUP,
            updates: DEFAULT_UPDATES,
            interval_ms: DEFAULT_INTERVAL_MS,
            poll_interval_ms: DEFAULT_POLL_INTERVAL_MS,
            timeout_ms: DEFAULT_TIMEOUT_MS,
            scenario: None,
            seed: DEFAULT_SEED,
            allow_heavy: false,
            max_duration_ms: DEFAULT_MAX_DURATION_MS,
            max_errors: DEFAULT_MAX_ERRORS,
            max_divergences: DEFAULT_MAX_DIVERGENCES,
            max_backlog: DEFAULT_MAX_BACKLOG,
            metrics_addr: None,
            metrics_out: None,
        };

        if let Some(size) = scenario {
            let spec = size.spec();
            config.scenario = Some(size);
            config.warmup = spec.warmup;
            config.updates = spec.updates;
            config.interval_ms = spec.interval_ms;
            config.poll_interval_ms = spec.poll_interval_ms;
            config.timeout_ms = spec.timeout_ms;
            config.max_duration_ms = spec.max_duration_ms;
            config.max_backlog = spec.max_backlog;
        }
        if let Some(value) = url {
            config.url = value;
        }
        if let Some(value) = warmup {
            config.warmup = value;
        }
        if let Some(value) = updates {
            config.updates = value;
        }
        if let Some(value) = interval_ms {
            config.interval_ms = value;
        }
        if let Some(value) = poll_interval_ms {
            config.poll_interval_ms = value;
        }
        if let Some(value) = timeout_ms {
            config.timeout_ms = value;
        }
        if let Some(value) = seed {
            config.seed = value;
        }
        config.allow_heavy = allow_heavy;
        if let Some(value) = max_duration_ms {
            config.max_duration_ms = value;
        }
        if let Some(value) = max_errors {
            config.max_errors = value;
        }
        if let Some(value) = max_divergences {
            config.max_divergences = value;
        }
        if let Some(value) = max_backlog {
            config.max_backlog = value;
        }
        config.metrics_addr = metrics_addr;
        config.metrics_out = metrics_out;
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> Result<(), String> {
        if self.url.trim().is_empty() {
            return Err("--url must not be empty".to_string());
        }
        if let Some(size) = self.scenario {
            if size.spec().heavy && !self.allow_heavy {
                return Err(format!(
                    "scenario {} is heavy; pass --allow-heavy to opt in",
                    size.as_str()
                ));
            }
            if self.warmup > 10_000 {
                return Err("--warmup must be <= 10000 with a scenario".to_string());
            }
            if !(1..=1_000_000).contains(&self.updates) {
                return Err("--updates must be between 1 and 1000000 with a scenario".to_string());
            }
        } else {
            if self.warmup > 1_000 {
                return Err("--warmup must be <= 1000".to_string());
            }
            if !(1..=1_000).contains(&self.updates) {
                return Err("--updates must be between 1 and 1000".to_string());
            }
        }
        if !(1..=1_000).contains(&self.interval_ms) {
            return Err("--interval-ms must be between 1 and 1000".to_string());
        }
        if !(1..=1_000).contains(&self.poll_interval_ms) {
            return Err("--poll-interval-ms must be between 1 and 1000".to_string());
        }
        if !(100..=10_000).contains(&self.timeout_ms) {
            return Err("--timeout-ms must be between 100 and 10000".to_string());
        }
        if !(1..=3_600_000).contains(&self.max_duration_ms) {
            return Err("--max-duration-ms must be between 1 and 3600000".to_string());
        }
        if self.max_errors > 1_000_000 {
            return Err("--max-errors must be <= 1000000".to_string());
        }
        if self.max_divergences > 1_000_000 {
            return Err("--max-divergences must be <= 1000000".to_string());
        }
        if self.max_backlog > 100_000_000 {
            return Err("--max-backlog must be <= 100000000".to_string());
        }
        if let Some(addr) = &self.metrics_addr
            && addr.trim().is_empty()
        {
            return Err("--metrics-addr must not be empty".to_string());
        }
        if let Some(path) = &self.metrics_out
            && path.trim().is_empty()
        {
            return Err("--metrics-out must not be empty".to_string());
        }
        Ok(())
    }

    fn final_seq(&self) -> u64 {
        self.warmup + self.updates
    }

    fn target_rate_hz(&self) -> f64 {
        1_000.0 / self.interval_ms as f64
    }

    fn scenario_json(&self) -> Value {
        match self.scenario {
            Some(size) => {
                let spec = size.spec();
                json!({
                    "size": size.as_str(),
                    "seed": self.seed,
                    "agents": spec.agents,
                    "connected_players": spec.connected_players,
                    "tiles": spec.tiles,
                    "heavy": spec.heavy,
                    "allow_heavy": self.allow_heavy,
                    "schedule": "seeded-jitter-80-120pct",
                    "trace_fingerprint": scenario::trace_fingerprint(size, self.seed)
                })
            }
            None => json!({
                "size": "custom",
                "seed": self.seed,
                "schedule": "fixed-interval"
            }),
        }
    }
}

fn next_value(args: &mut impl Iterator<Item = String>, flag: &str) -> Result<String, String> {
    args.next()
        .ok_or_else(|| format!("{flag} requires a value"))
}

fn parse_number(args: &mut impl Iterator<Item = String>, flag: &str) -> Result<u64, String> {
    let value = next_value(args, flag)?;
    value
        .parse::<u64>()
        .map_err(|_| format!("{flag} requires a non-negative integer, got {value:?}"))
}

fn print_help() {
    println!(
        "load-lab {WORKLOAD_VERSION}\n\
         Usage: load-lab [--url URL] [--warmup N] [--updates N] [--interval-ms N]\n\
                         [--poll-interval-ms N] [--timeout-ms N]\n\
                         [--scenario XS|S|M|L|XL] [--seed N] [--allow-heavy]\n\
                         [--max-duration-ms N] [--max-errors N] [--max-divergences N]\n\
                         [--max-backlog N] [--metrics-addr HOST:PORT] [--metrics-out PATH]\n\
         Defaults: url={DEFAULT_URL} warmup={DEFAULT_WARMUP} updates={DEFAULT_UPDATES} \
         interval-ms={DEFAULT_INTERVAL_MS} poll-interval-ms={DEFAULT_POLL_INTERVAL_MS} \
         timeout-ms={DEFAULT_TIMEOUT_MS} seed={DEFAULT_SEED}\n\
         Stop limits: max-duration-ms={DEFAULT_MAX_DURATION_MS} max-errors={DEFAULT_MAX_ERRORS} \
         max-divergences={DEFAULT_MAX_DIVERGENCES} max-backlog={DEFAULT_MAX_BACKLOG}\n\
         Heavy scenarios L and XL require --allow-heavy. max-errors=0, max-divergences=0 \
         or max-backlog=0 disables that limit."
    );
}

struct Names {
    table: String,
    channel: String,
    function: String,
    trigger: String,
}

impl Names {
    fn new() -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos() as u64;
        let suffix = format!("{}_{nanos:016x}", process::id());
        Self {
            table: format!("fm_load_{suffix}"),
            channel: format!("fm_load_ch_{suffix}"),
            function: format!("fm_load_fn_{suffix}"),
            trigger: "fm_load_notify".to_string(),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum StopReason {
    #[default]
    Completed,
    MaxDuration,
    MaxErrors,
    MaxDivergences,
    MaxBacklog,
}

impl StopReason {
    fn as_str(self) -> &'static str {
        match self {
            Self::Completed => "completed",
            Self::MaxDuration => "max_duration",
            Self::MaxErrors => "max_errors",
            Self::MaxDivergences => "max_divergences",
            Self::MaxBacklog => "max_backlog",
        }
    }

    fn code(self) -> u8 {
        match self {
            Self::Completed => 1,
            Self::MaxDuration => 2,
            Self::MaxErrors => 3,
            Self::MaxDivergences => 4,
            Self::MaxBacklog => 5,
        }
    }

    fn from_code(code: u8) -> Self {
        match code {
            2 => Self::MaxDuration,
            3 => Self::MaxErrors,
            4 => Self::MaxDivergences,
            5 => Self::MaxBacklog,
            _ => Self::Completed,
        }
    }
}

#[derive(Default)]
struct Shared {
    last_observed: AtomicI64,
    max_backlog: AtomicI64,
    stop_reason: AtomicU8,
    errors: AtomicU64,
    divergences: AtomicU64,
    attempted: AtomicU64,
    written: AtomicU64,
}

impl Shared {
    fn new() -> Self {
        Self::default()
    }

    fn is_stopped(&self) -> bool {
        self.stop_reason.load(Ordering::Relaxed) != 0
    }

    fn request_stop(&self, reason: StopReason) {
        let _ = self.stop_reason.compare_exchange(
            0,
            reason.code(),
            Ordering::Relaxed,
            Ordering::Relaxed,
        );
    }

    fn stop_reason(&self) -> StopReason {
        StopReason::from_code(self.stop_reason.load(Ordering::Relaxed))
    }

    fn record_error(&self, config: &Config) {
        let count = self.errors.fetch_add(1, Ordering::Relaxed) + 1;
        if config.max_errors > 0 && count >= config.max_errors {
            self.request_stop(StopReason::MaxErrors);
        }
    }

    fn record_divergence(&self, config: &Config) {
        let count = self.divergences.fetch_add(1, Ordering::Relaxed) + 1;
        if config.max_divergences > 0 && count >= config.max_divergences {
            self.request_stop(StopReason::MaxDivergences);
        }
    }
}

#[derive(Clone, Debug)]
struct Observation {
    value: i64,
    observed_at_ns: u64,
}

#[derive(Clone, Debug)]
struct WriteSample {
    seq: u64,
    before_update_ns: u64,
    after_update_ns: u64,
}

#[derive(Clone, Debug, Default)]
struct WriterReport {
    samples: Vec<WriteSample>,
    errors: Vec<String>,
    last_seq: u64,
    max_backlog: u64,
    attempted: u64,
}

#[derive(Clone, Debug, Default)]
struct ReaderReport {
    observations: Vec<Observation>,
    errors: Vec<String>,
}

#[derive(Clone, Debug, Default)]
struct RawRun {
    writer: WriterReport,
    reader: ReaderReport,
    errors: Vec<String>,
    final_select: Option<i64>,
    stop_reason: StopReason,
}

fn elapsed_ns(origin: Instant) -> u64 {
    origin.elapsed().as_nanos().min(u128::from(u64::MAX)) as u64
}

async fn connect(url: &str) -> Result<Client, String> {
    let (client, connection) = tokio_postgres::connect(url, NoTls)
        .await
        .map_err(|err| format!("connect failed: {err}"))?;
    tokio::spawn(async move {
        let _ = connection.await;
    });
    Ok(client)
}

async fn prepare_with_timeout(
    client: &Client,
    sql: &str,
    wait: Duration,
) -> Result<Statement, String> {
    timeout(wait, client.prepare(sql))
        .await
        .map_err(|_| "prepare timed out".to_string())?
        .map_err(|err| format!("prepare failed: {err}"))
}

async fn query_select(client: &Client, stmt: &Statement, wait: Duration) -> Result<i64, String> {
    let query = async {
        let row = client
            .query_one(stmt, &[])
            .await
            .map_err(|err| format!("select failed: {err}"))?;
        row.try_get::<_, i64>(0)
            .map_err(|err| format!("select value decode failed: {err}"))
    };
    timeout(wait, query)
        .await
        .map_err(|_| "select timed out".to_string())?
}

async fn execute_update(
    client: &Client,
    stmt: &Statement,
    value: i64,
    wait: Duration,
) -> Result<(), String> {
    let update = async {
        let row = client
            .query_one(stmt, &[&value])
            .await
            .map_err(|err| format!("update failed: {err}"))?;
        let id: i32 = row
            .try_get(0)
            .map_err(|err| format!("update id decode failed: {err}"))?;
        let got: i64 = row
            .try_get(1)
            .map_err(|err| format!("update value decode failed: {err}"))?;
        if id != 1 || got != value {
            return Err(format!(
                "update returned id={id} value={got}, expected 1 {value}"
            ));
        }
        Ok(())
    };
    timeout(wait, update)
        .await
        .map_err(|_| "update timed out".to_string())?
}

async fn sleep_until_or_stop(target: Instant, shared: &Shared) {
    loop {
        if shared.is_stopped() {
            return;
        }
        let Some(remaining) = target.checked_duration_since(Instant::now()) else {
            return;
        };
        tokio::time::sleep(remaining.min(WAIT_SLICE)).await;
    }
}

async fn sleep_or_stop(wait: Duration, shared: &Shared) {
    sleep_until_or_stop(Instant::now() + wait, shared).await;
}

async fn with_stop_timer<F: Future>(config: &Config, shared: &Arc<Shared>, future: F) -> F::Output {
    let timer_shared = Arc::clone(shared);
    let duration = Duration::from_millis(config.max_duration_ms);
    let timer = tokio::spawn(async move {
        tokio::time::sleep(duration).await;
        timer_shared.request_stop(StopReason::MaxDuration);
    });
    let output = future.await;
    timer.abort();
    output
}

struct WriteSchedule {
    offset: Duration,
    interval: Duration,
    rng: Option<SeededSchedule>,
}

impl WriteSchedule {
    fn new(config: &Config, phase: u64) -> Self {
        Self {
            offset: Duration::ZERO,
            interval: Duration::from_millis(config.interval_ms),
            rng: config
                .scenario
                .map(|size| SeededSchedule::new(size, config.seed, phase)),
        }
    }

    fn next_target(&mut self, start: Instant) -> Instant {
        let target = start + self.offset;
        let delay = match &mut self.rng {
            Some(rng) => rng.next_delay(),
            None => self.interval,
        };
        self.offset += delay;
        target
    }
}

fn observe(
    shared: &Shared,
    observations: &mut Vec<Observation>,
    value: i64,
    origin: Instant,
    warmup: u64,
    expected_final: i64,
    previous: &mut Option<i64>,
) -> bool {
    let now = elapsed_ns(origin);
    shared.last_observed.fetch_max(value, Ordering::Relaxed);
    let mut divergent = false;
    if value > 0 && value as u64 > warmup {
        if value > expected_final || value < 1 {
            divergent = true;
        }
        if let Some(prev) = *previous
            && value < prev
        {
            divergent = true;
        }
        *previous = Some(value);
        observations.push(Observation {
            value,
            observed_at_ns: now,
        });
    }
    divergent
}

async fn run_writer(
    client: &Client,
    table: &str,
    config: &Config,
    shared: &Shared,
    origin: Instant,
) -> WriterReport {
    let mut report = WriterReport::default();
    let wait = Duration::from_millis(config.timeout_ms);
    let sql = format!("update {table} set value = $1 where id = 1 returning id, value");
    let stmt = match prepare_with_timeout(client, &sql, wait).await {
        Ok(stmt) => stmt,
        Err(err) => {
            report.errors.push(err);
            shared.record_error(config);
            return report;
        }
    };
    let mut warmup_schedule = WriteSchedule::new(config, 1);
    let warmup_start = Instant::now();
    for index in 0..config.warmup {
        if shared.is_stopped() {
            return report;
        }
        let target = warmup_schedule.next_target(warmup_start);
        sleep_until_or_stop(target, shared).await;
        if shared.is_stopped() {
            return report;
        }
        let seq = index + 1;
        if let Err(err) = execute_update(client, &stmt, seq as i64, wait).await {
            report
                .errors
                .push(format!("warmup update {seq} failed: {err}"));
            shared.record_error(config);
            if shared.is_stopped() {
                return report;
            }
        }
    }
    if config.warmup > 0 && !shared.is_stopped() {
        let deadline = Instant::now() + wait;
        while shared.last_observed.load(Ordering::Relaxed) < config.warmup as i64 {
            if shared.is_stopped() {
                return report;
            }
            if Instant::now() >= deadline {
                report
                    .errors
                    .push("timed out waiting for warmup observation".to_string());
                shared.record_error(config);
                return report;
            }
            sleep_or_stop(Duration::from_millis(1), shared).await;
        }
    }
    let measure_start = Instant::now();
    let mut measure_schedule = WriteSchedule::new(config, 2);
    for index in 0..config.updates {
        if shared.is_stopped() {
            break;
        }
        let target = measure_schedule.next_target(measure_start);
        sleep_until_or_stop(target, shared).await;
        if shared.is_stopped() {
            break;
        }
        let seq = config.warmup + index + 1;
        let before = elapsed_ns(origin);
        report.attempted = report.attempted.saturating_add(1);
        shared.attempted.fetch_add(1, Ordering::Relaxed);
        match execute_update(client, &stmt, seq as i64, wait).await {
            Ok(()) => {
                let after = elapsed_ns(origin);
                report.samples.push(WriteSample {
                    seq,
                    before_update_ns: before,
                    after_update_ns: after,
                });
                report.last_seq = seq;
                shared.written.fetch_add(1, Ordering::Relaxed);
                let observed = shared.last_observed.load(Ordering::Relaxed);
                let backlog = (seq as i64 - observed).max(0);
                shared.max_backlog.fetch_max(backlog, Ordering::Relaxed);
                if config.max_backlog > 0 && backlog as u64 >= config.max_backlog {
                    shared.request_stop(StopReason::MaxBacklog);
                    break;
                }
            }
            Err(err) => {
                report.errors.push(format!("update {seq} failed: {err}"));
                shared.record_error(config);
                if shared.is_stopped() {
                    break;
                }
            }
        }
    }
    report.max_backlog = shared.max_backlog.load(Ordering::Relaxed).max(0) as u64;
    report
}

async fn run_polling_reader(
    client: &Client,
    stmt: &Statement,
    config: &Config,
    shared: &Shared,
    origin: Instant,
) -> ReaderReport {
    let mut report = ReaderReport::default();
    let wait = Duration::from_millis(config.timeout_ms);
    let interval = Duration::from_millis(config.poll_interval_ms);
    let final_seq = config.final_seq() as i64;
    let mut previous = None;
    loop {
        if shared.is_stopped() {
            break;
        }
        match query_select(client, stmt, wait).await {
            Ok(value) => {
                let divergent = observe(
                    shared,
                    &mut report.observations,
                    value,
                    origin,
                    config.warmup,
                    final_seq,
                    &mut previous,
                );
                if divergent {
                    shared.record_divergence(config);
                    if shared.is_stopped() {
                        break;
                    }
                }
                if value >= final_seq {
                    break;
                }
            }
            Err(err) => {
                report.errors.push(err);
                shared.record_error(config);
                if shared.is_stopped() {
                    break;
                }
            }
        }
        sleep_or_stop(interval, shared).await;
    }
    report
}

async fn run_listen_reader(
    client: &Client,
    notifications: &mut mpsc::UnboundedReceiver<tokio_postgres::Notification>,
    stmt: &Statement,
    config: &Config,
    shared: &Shared,
    origin: Instant,
) -> ReaderReport {
    let mut report = ReaderReport::default();
    let wait = Duration::from_millis(config.timeout_ms);
    let final_seq = config.final_seq() as i64;
    let mut previous = None;
    loop {
        if shared.is_stopped() {
            break;
        }
        match timeout(WAIT_SLICE, notifications.recv()).await {
            Ok(Some(_notification)) => match query_select(client, stmt, wait).await {
                Ok(value) => {
                    let divergent = observe(
                        shared,
                        &mut report.observations,
                        value,
                        origin,
                        config.warmup,
                        final_seq,
                        &mut previous,
                    );
                    if divergent {
                        shared.record_divergence(config);
                        if shared.is_stopped() {
                            break;
                        }
                    }
                    if value >= final_seq {
                        break;
                    }
                }
                Err(err) => {
                    report.errors.push(err);
                    shared.record_error(config);
                    if shared.is_stopped() {
                        break;
                    }
                }
            },
            Ok(None) => {
                report.errors.push("notification stream ended".to_string());
                shared.record_error(config);
                break;
            }
            Err(_) => {}
        }
    }
    report
}

fn snapshot_value(snapshot: &Snapshot) -> Result<i64, String> {
    if snapshot.rows.len() != 1 {
        return Err(format!(
            "expected 1 subscription row, got {}",
            snapshot.rows.len()
        ));
    }
    let row = &snapshot.rows[0];
    let id = row
        .get(&snapshot.columns, "id")
        .ok_or_else(|| "snapshot missing id column".to_string())?;
    if id.as_deref() != Some("1") {
        return Err(format!("unexpected subscription id: {id:?}"));
    }
    let value = row
        .get(&snapshot.columns, "value")
        .ok_or_else(|| "snapshot missing value column".to_string())?
        .as_deref()
        .ok_or_else(|| "snapshot value is null".to_string())?;
    value
        .parse::<i64>()
        .map_err(|err| format!("invalid snapshot value {value:?}: {err}"))
}

async fn run_kyber_reader(
    subscription: &mut LiveSubscription,
    config: &Config,
    shared: &Shared,
    origin: Instant,
) -> ReaderReport {
    let mut report = ReaderReport::default();
    let final_seq = config.final_seq() as i64;
    let mut previous = None;
    loop {
        if shared.is_stopped() {
            break;
        }
        match timeout(WAIT_SLICE, subscription.next()).await {
            Ok(Some(Ok(delivery))) => match snapshot_value(&delivery.snapshot) {
                Ok(value) => {
                    let divergent = observe(
                        shared,
                        &mut report.observations,
                        value,
                        origin,
                        config.warmup,
                        final_seq,
                        &mut previous,
                    );
                    if divergent {
                        shared.record_divergence(config);
                        if shared.is_stopped() {
                            break;
                        }
                    }
                    if value >= final_seq {
                        break;
                    }
                }
                Err(err) => {
                    report.errors.push(err);
                    shared.record_error(config);
                    break;
                }
            },
            Ok(Some(Err(err))) => {
                report.errors.push(format!("kyber delivery failed: {err}"));
                shared.record_error(config);
                break;
            }
            Ok(None) => {
                report
                    .errors
                    .push("kyber subscription stream ended".to_string());
                shared.record_error(config);
                break;
            }
            Err(_) => {}
        }
    }
    report
}

async fn run_polling(
    config: &Config,
    table: &str,
    shared: &Arc<Shared>,
    origin: Instant,
) -> RawRun {
    let mut raw = RawRun::default();
    let wait = Duration::from_millis(config.timeout_ms);
    let writer_client = match connect(&config.url).await {
        Ok(client) => client,
        Err(err) => {
            raw.errors.push(format!("writer {err}"));
            shared.record_error(config);
            return raw;
        }
    };
    let reader_client = match connect(&config.url).await {
        Ok(client) => client,
        Err(err) => {
            raw.errors.push(format!("reader {err}"));
            shared.record_error(config);
            return raw;
        }
    };
    let sql = format!("select value from {table} where id = 1");
    let stmt = match prepare_with_timeout(&reader_client, &sql, wait).await {
        Ok(stmt) => stmt,
        Err(err) => {
            raw.errors.push(err);
            shared.record_error(config);
            return raw;
        }
    };
    let (writer, reader) = with_stop_timer(config, shared, async {
        tokio::join!(
            run_writer(&writer_client, table, config, shared.as_ref(), origin),
            run_polling_reader(&reader_client, &stmt, config, shared.as_ref(), origin)
        )
    })
    .await;
    raw.writer = writer;
    raw.reader = reader;
    raw
}

async fn run_listen_notify(
    config: &Config,
    names: &Names,
    shared: &Arc<Shared>,
    origin: Instant,
) -> RawRun {
    let mut raw = RawRun::default();
    let wait = Duration::from_millis(config.timeout_ms);
    let writer_client = match connect(&config.url).await {
        Ok(client) => client,
        Err(err) => {
            raw.errors.push(format!("writer {err}"));
            shared.record_error(config);
            return raw;
        }
    };
    let (listener_client, mut connection) = match tokio_postgres::connect(&config.url, NoTls).await
    {
        Ok(pair) => pair,
        Err(err) => {
            raw.errors.push(format!("listener connect failed: {err}"));
            shared.record_error(config);
            return raw;
        }
    };
    let (notify_tx, mut notify_rx) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        loop {
            match poll_fn(|cx| connection.poll_message(cx)).await {
                Some(Ok(AsyncMessage::Notification(notification))) => {
                    if notify_tx.send(notification).is_err() {
                        break;
                    }
                }
                Some(Ok(_)) => {}
                Some(Err(_)) | None => break,
            }
        }
    });
    let listen_sql = format!("LISTEN {}", names.channel);
    if let Err(err) = timeout(wait, listener_client.batch_execute(&listen_sql))
        .await
        .map_err(|_| "LISTEN timed out".to_string())
        .and_then(|res| res.map_err(|err| format!("LISTEN failed: {err}")))
    {
        raw.errors.push(err);
        shared.record_error(config);
        return raw;
    }
    let sql = format!("select value from {} where id = 1", names.table);
    let stmt = match prepare_with_timeout(&listener_client, &sql, wait).await {
        Ok(stmt) => stmt,
        Err(err) => {
            raw.errors.push(err);
            shared.record_error(config);
            return raw;
        }
    };
    let (writer, reader) = with_stop_timer(config, shared, async {
        tokio::join!(
            run_writer(
                &writer_client,
                &names.table,
                config,
                shared.as_ref(),
                origin
            ),
            run_listen_reader(
                &listener_client,
                &mut notify_rx,
                &stmt,
                config,
                shared.as_ref(),
                origin
            )
        )
    })
    .await;
    raw.writer = writer;
    raw.reader = reader;
    raw
}

async fn run_kyber(config: &Config, table: &str, shared: &Arc<Shared>, origin: Instant) -> RawRun {
    let mut raw = RawRun::default();
    let writer_client = match connect(&config.url).await {
        Ok(client) => client,
        Err(err) => {
            raw.errors.push(format!("writer {err}"));
            shared.record_error(config);
            return raw;
        }
    };
    let live = match LiveClient::connect(&config.url).await {
        Ok(client) => client,
        Err(err) => {
            raw.errors.push(format!("kyber connect failed: {err}"));
            shared.record_error(config);
            return raw;
        }
    };
    let sql = format!("select id, value from {table} where id = 1 order by id");
    let mut subscription = match live
        .subscribe_with(
            sql,
            Vec::new(),
            SubscriptionOptions::new().key_columns(["id"]),
        )
        .await
    {
        Ok(subscription) => subscription,
        Err(err) => {
            raw.errors.push(format!("kyber subscribe failed: {err}"));
            shared.record_error(config);
            return raw;
        }
    };
    match snapshot_value(subscription.initial_snapshot()) {
        Ok(0) => {}
        Ok(value) => {
            raw.errors
                .push(format!("unexpected initial snapshot value {value}"));
            shared.record_error(config);
            let _ = subscription.unsubscribe().await;
            let _ = live.close().await;
            return raw;
        }
        Err(err) => {
            raw.errors.push(err);
            shared.record_error(config);
            let _ = subscription.unsubscribe().await;
            let _ = live.close().await;
            return raw;
        }
    }
    let (writer, reader) = with_stop_timer(config, shared, async {
        tokio::join!(
            run_writer(&writer_client, table, config, shared.as_ref(), origin),
            run_kyber_reader(&mut subscription, config, shared.as_ref(), origin)
        )
    })
    .await;
    raw.writer = writer;
    raw.reader = reader;
    if let Err(err) = subscription.unsubscribe().await {
        raw.errors.push(format!("kyber unsubscribe failed: {err}"));
    }
    if let Err(err) = live.close().await {
        raw.errors.push(format!("kyber close failed: {err}"));
    }
    raw
}

fn percentile(sorted: &[u64], p: u32) -> Option<u64> {
    if sorted.is_empty() {
        return None;
    }
    let rank = (p as usize * sorted.len()).div_ceil(100).max(1);
    Some(sorted[rank.min(sorted.len()) - 1])
}

fn analyze(strategy: &str, settings: Value, config: &Config, raw: &RawRun) -> Value {
    let expected_final = config.final_seq() as i64;
    let mut errors = raw.errors.clone();
    errors.extend(raw.writer.errors.iter().cloned());
    errors.extend(raw.reader.errors.iter().cloned());

    let mut divergences = Vec::new();
    let mut previous: Option<i64> = None;
    for observation in &raw.reader.observations {
        if observation.value <= 0 || observation.value > expected_final {
            divergences.push(format!(
                "observation out of range: value={} at {}ns",
                observation.value, observation.observed_at_ns
            ));
        }
        if let Some(prev) = previous
            && observation.value < prev
        {
            divergences.push(format!(
                "non-monotonic observation: {prev} -> {} at {}ns",
                observation.value, observation.observed_at_ns
            ));
        }
        previous = Some(observation.value);
    }

    let final_observed = raw.reader.observations.last().map(|obs| obs.value);
    let final_match =
        final_observed == Some(expected_final) && raw.final_select == Some(expected_final);
    if !final_match {
        divergences.push(format!(
            "final state mismatch: expected={expected_final}, select={:?}, observed={:?}",
            raw.final_select, final_observed
        ));
    }

    let mut latencies = Vec::new();
    let mut latency_raw = Vec::new();
    let mut coalesced = 0_u64;
    let mut observed_updates = 0_u64;
    let mut unobserved = 0_u64;
    for sample in &raw.writer.samples {
        let found = raw
            .reader
            .observations
            .iter()
            .find(|obs| obs.value >= sample.seq as i64);
        match found {
            Some(obs) => {
                if obs.observed_at_ns < sample.before_update_ns {
                    divergences.push(format!("observation before update for seq {}", sample.seq));
                }
                let latency = obs.observed_at_ns.saturating_sub(sample.before_update_ns);
                let is_coalesced = obs.value > sample.seq as i64;
                if is_coalesced {
                    coalesced += 1;
                }
                observed_updates += 1;
                latencies.push(latency);
                latency_raw.push(json!({
                    "seq": sample.seq,
                    "observed_value": obs.value,
                    "latency_ns": latency,
                    "coalesced": is_coalesced
                }));
            }
            None => {
                unobserved += 1;
                latency_raw.push(json!({
                    "seq": sample.seq,
                    "observed_value": null,
                    "latency_ns": null,
                    "coalesced": false
                }));
            }
        }
    }
    latencies.sort_unstable();
    let p50 = percentile(&latencies, 50);
    let p95 = percentile(&latencies, 95);
    let p99 = percentile(&latencies, 99);

    let written_count = raw.writer.samples.len() as u64;
    let attempted_count = raw.writer.attempted.max(written_count);
    let first_ns = raw
        .writer
        .samples
        .first()
        .map(|sample| sample.before_update_ns);
    let last_write_ns = raw
        .writer
        .samples
        .last()
        .map(|sample| sample.after_update_ns);
    let last_obs_ns = raw.reader.observations.last().map(|obs| obs.observed_at_ns);
    let end_ns = match (last_write_ns, last_obs_ns) {
        (Some(a), Some(b)) => a.max(b),
        (Some(a), None) => a,
        (None, Some(b)) => b,
        (None, None) => 0,
    };
    let span_ns = first_ns.map_or(0, |start| end_ns.saturating_sub(start));
    let (written_rate_hz, observed_rate_hz, offered_rate_hz) = if span_ns > 0 {
        (
            written_count as f64 * 1e9 / span_ns as f64,
            observed_updates as f64 * 1e9 / span_ns as f64,
            attempted_count as f64 * 1e9 / span_ns as f64,
        )
    } else {
        (0.0, 0.0, 0.0)
    };
    let final_backlog = final_observed
        .map(|value| (expected_final - value).max(0) as u64)
        .unwrap_or(expected_final.max(0) as u64);

    let raw_writes: Vec<Value> = raw
        .writer
        .samples
        .iter()
        .map(|sample| {
            json!({
                "seq": sample.seq,
                "before_update_ns": sample.before_update_ns,
                "after_update_ns": sample.after_update_ns
            })
        })
        .collect();
    let raw_observations: Vec<Value> = raw
        .reader
        .observations
        .iter()
        .map(|obs| {
            json!({
                "value": obs.value,
                "observed_at_ns": obs.observed_at_ns
            })
        })
        .collect();

    json!({
        "strategy": strategy,
        "settings": settings,
        "workload_version": WORKLOAD_VERSION,
        "stop_reason": raw.stop_reason.as_str(),
        "workload": {
            "warmup": config.warmup,
            "updates": config.updates,
            "interval_ms": config.interval_ms,
            "target_rate_hz": config.target_rate_hz(),
            "timeout_ms": config.timeout_ms
        },
        "counts": {
            "written": written_count,
            "attempted": attempted_count,
            "observed": observed_updates,
            "coalesced": coalesced,
            "unobserved": unobserved
        },
        "divergent": !divergences.is_empty(),
        "divergences": divergences,
        "final_select_value": raw.final_select,
        "final_observed_value": final_observed,
        "final_match": final_match,
        "errors": errors,
        "summary": {
            "offered_rate_hz": offered_rate_hz,
            "delivered_rate_hz": written_rate_hz,
            "written_rate_hz": written_rate_hz,
            "observed_rate_hz": observed_rate_hz,
            "latency_ns": {
                "p50": p50,
                "p95": p95,
                "p99": p99
            },
            "backlog": {
                "max": raw.writer.max_backlog,
                "final": final_backlog
            }
        },
        "raw": {
            "writes": raw_writes,
            "observations": raw_observations,
            "latency_by_update": latency_raw
        }
    })
}

async fn query_wal_lsn(client: &Client, wait: Duration) -> Result<String, String> {
    let query = async {
        let row = client
            .query_one("select pg_current_wal_lsn()::text", &[])
            .await
            .map_err(|err| format!("wal lsn query failed: {err}"))?;
        row.try_get::<_, String>(0)
            .map_err(|err| format!("wal lsn decode failed: {err}"))
    };
    timeout(wait, query)
        .await
        .map_err(|_| "wal lsn query timed out".to_string())?
}

async fn query_wal_delta(
    client: &Client,
    start_lsn: &str,
    wait: Duration,
) -> Result<(String, i64), String> {
    let params: [&(dyn tokio_postgres::types::ToSql + Sync); 1] = [&start_lsn];
    let query = async {
        let row = client
            .query_one(
                "select pg_current_wal_lsn()::text, \
                 pg_wal_lsn_diff(pg_current_wal_lsn(), $1::text::pg_lsn)::bigint",
                &params,
            )
            .await
            .map_err(|err| format!("wal delta query failed: {err}"))?;
        let end: String = row
            .try_get(0)
            .map_err(|err| format!("wal end lsn decode failed: {err}"))?;
        let delta: i64 = row
            .try_get(1)
            .map_err(|err| format!("wal delta decode failed: {err}"))?;
        Ok((end, delta))
    };
    timeout(wait, query)
        .await
        .map_err(|_| "wal delta query timed out".to_string())?
}

async fn measure_wal(client: &Client, wait: Duration, start: Result<String, String>) -> Value {
    let start_lsn = match start {
        Ok(value) => value,
        Err(err) => {
            return json!({
                "start_lsn": null,
                "end_lsn": null,
                "delta_bytes": null,
                "error": err
            });
        }
    };
    match query_wal_delta(client, &start_lsn, wait).await {
        Ok((end_lsn, delta_bytes)) => json!({
            "start_lsn": start_lsn,
            "end_lsn": end_lsn,
            "delta_bytes": delta_bytes,
            "error": null
        }),
        Err(err) => json!({
            "start_lsn": start_lsn,
            "end_lsn": null,
            "delta_bytes": null,
            "error": err
        }),
    }
}

fn resource_json(snapshot: &ResourceSnapshot) -> Value {
    json!({
        "source": "linux /proc/self/stat + /proc/self/statm",
        "scope": "load-lab generator process (all threads)",
        "cpu_seconds": snapshot.cpu_seconds,
        "cpu_percent": snapshot.cpu_percent,
        "rss_bytes_peak": snapshot.rss_bytes_peak,
        "rss_bytes_last": snapshot.rss_bytes_last,
        "samples": snapshot.samples,
        "wall_seconds": snapshot.wall_seconds,
        "error": snapshot.error
    })
}

fn update_metrics_from_report(metrics: &MetricsStore, strategy: &str, report: &Value) {
    metrics.update_strategy(strategy, |entry: &mut StrategyMetrics| {
        let summary = &report["summary"];
        let resources = &report["resources"];
        let counts = &report["counts"];
        entry.offered_rate_hz = summary["offered_rate_hz"].as_f64().unwrap_or(0.0);
        entry.delivered_rate_hz = summary["delivered_rate_hz"].as_f64().unwrap_or(0.0);
        entry.observed_rate_hz = summary["observed_rate_hz"].as_f64().unwrap_or(0.0);
        entry.backlog_max = summary["backlog"]["max"].as_u64().unwrap_or(0);
        entry.backlog_final = summary["backlog"]["final"].as_u64().unwrap_or(0);
        entry.latency_p50_s = summary["latency_ns"]["p50"]
            .as_u64()
            .map(|ns| ns as f64 / 1e9);
        entry.latency_p95_s = summary["latency_ns"]["p95"]
            .as_u64()
            .map(|ns| ns as f64 / 1e9);
        entry.latency_p99_s = summary["latency_ns"]["p99"]
            .as_u64()
            .map(|ns| ns as f64 / 1e9);
        entry.generator_cpu_seconds = resources["generator"]["cpu_seconds"]
            .as_f64()
            .unwrap_or(0.0);
        entry.generator_cpu_percent = resources["generator"]["cpu_percent"]
            .as_f64()
            .unwrap_or(0.0);
        entry.generator_rss_bytes_peak = resources["generator"]["rss_bytes_peak"]
            .as_u64()
            .unwrap_or(0);
        entry.generator_rss_bytes_last = resources["generator"]["rss_bytes_last"]
            .as_u64()
            .unwrap_or(0);
        entry.wal_delta_bytes = resources["postgres_wal"]["delta_bytes"]
            .as_i64()
            .unwrap_or(0);
        entry.final_match = report["final_match"].as_bool().unwrap_or(false);
        entry.divergent = report["divergent"].as_bool().unwrap_or(false);
        entry.written = counts["written"].as_u64().unwrap_or(0);
        entry.observed = counts["observed"].as_u64().unwrap_or(0);
        entry.coalesced = counts["coalesced"].as_u64().unwrap_or(0);
        entry.unobserved = counts["unobserved"].as_u64().unwrap_or(0);
        entry.errors = report["errors"]
            .as_array()
            .map_or(0, |errors| errors.len() as u64);
        entry.stop_reason = report["stop_reason"]
            .as_str()
            .unwrap_or("unknown")
            .to_string();
        entry.completed = true;
    });
}

struct LiveMetricsTask {
    done: Arc<AtomicBool>,
    handle: tokio::task::JoinHandle<()>,
}

impl LiveMetricsTask {
    async fn finish(self) {
        self.done.store(true, Ordering::Relaxed);
        let _ = self.handle.await;
    }
}

fn spawn_live_metrics(
    store: MetricsStore,
    strategy: &'static str,
    shared: Arc<Shared>,
    origin: Instant,
) -> LiveMetricsTask {
    let done = Arc::new(AtomicBool::new(false));
    let task_done = Arc::clone(&done);
    let handle = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_millis(100));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            ticker.tick().await;
            if task_done.load(Ordering::Relaxed) {
                break;
            }
            let elapsed = origin.elapsed().as_secs_f64().max(0.001);
            let attempted = shared.attempted.load(Ordering::Relaxed);
            let written = shared.written.load(Ordering::Relaxed);
            let backlog = shared.max_backlog.load(Ordering::Relaxed).max(0) as u64;
            let errors = shared.errors.load(Ordering::Relaxed);
            let divergences = shared.divergences.load(Ordering::Relaxed);
            store.update_strategy(strategy, |entry| {
                if !entry.completed {
                    entry.offered_rate_hz = attempted as f64 / elapsed;
                    entry.delivered_rate_hz = written as f64 / elapsed;
                    entry.backlog_max = backlog;
                    entry.errors = errors;
                    entry.divergent = divergences > 0;
                    entry.written = written;
                }
            });
        }
    });
    LiveMetricsTask { done, handle }
}

async fn cleanup(setup: &Client, names: &Names, wait: Duration) -> Result<(), String> {
    let sql = format!(
        "drop table if exists {}; drop function if exists {}();",
        names.table, names.function
    );
    timeout(wait, setup.batch_execute(&sql))
        .await
        .map_err(|_| "cleanup timed out".to_string())?
        .map_err(|err| format!("cleanup failed: {err}"))
}

async fn run(config: &Config, metrics: &MetricsStore) -> Result<Value, String> {
    if let Some(size) = config.scenario
        && size.spec().heavy
        && !config.allow_heavy
    {
        return Err(format!(
            "scenario {} is heavy; pass --allow-heavy to opt in",
            size.as_str()
        ));
    }
    let setup = connect(&config.url).await?;
    let names = Names::new();
    let wait = Duration::from_millis(config.timeout_ms);
    let create_sql = format!(
        "create table {table} (id integer primary key, value bigint not null); \
         insert into {table} (id, value) values (1, 0); \
         create function {function}() returns trigger language plpgsql as $$ \
         begin perform pg_notify('{channel}', NEW.value::text); return NEW; end $$; \
         create trigger {trigger} after update on {table} for each row \
         execute function {function}();",
        table = names.table,
        function = names.function,
        channel = names.channel,
        trigger = names.trigger
    );
    let setup_result = timeout(wait, setup.batch_execute(&create_sql))
        .await
        .map_err(|_| "setup timed out".to_string())
        .and_then(|res| res.map_err(|err| format!("setup failed: {err}")));
    if let Err(err) = setup_result {
        let _ = cleanup(&setup, &names, wait).await;
        return Err(err);
    }

    let select_sql = format!("select value from {} where id = 1", names.table);
    let select_stmt = match prepare_with_timeout(&setup, &select_sql, wait).await {
        Ok(stmt) => stmt,
        Err(err) => {
            let _ = cleanup(&setup, &names, wait).await;
            return Err(err);
        }
    };

    let workload_result: Result<Value, String> = async {
        let mut reports = Vec::new();
        for strategy in ["polling", "listen_notify", "kyber_client"] {
            let reset_sql = format!("update {} set value = 0 where id = 1", names.table);
            timeout(wait, setup.batch_execute(&reset_sql))
                .await
                .map_err(|_| "reset timed out".to_string())?
                .map_err(|err| format!("reset failed: {err}"))?;
            let wal_start = query_wal_lsn(&setup, wait).await;
            metrics.begin_strategy(strategy);
            let sampler = ResourceSampler::start();
            let shared = Arc::new(Shared::new());
            let origin = Instant::now();
            let live = spawn_live_metrics(metrics.clone(), strategy, Arc::clone(&shared), origin);
            let mut raw = match strategy {
                "polling" => run_polling(config, &names.table, &shared, origin).await,
                "listen_notify" => run_listen_notify(config, &names, &shared, origin).await,
                "kyber_client" => run_kyber(config, &names.table, &shared, origin).await,
                _ => unreachable!(),
            };
            live.finish().await;
            let resources = sampler.finish().await;
            let wal = measure_wal(&setup, wait, wal_start).await;
            match query_select(&setup, &select_stmt, wait).await {
                Ok(value) => raw.final_select = Some(value),
                Err(err) => {
                    raw.errors.push(format!("final select failed: {err}"));
                    shared.record_error(config);
                }
            }
            raw.stop_reason = shared.stop_reason();
            let settings = match strategy {
                "polling" => json!({"poll_interval_ms": config.poll_interval_ms}),
                "listen_notify" => json!({"mechanism": "LISTEN/NOTIFY then SELECT"}),
                "kyber_client" => json!({"crate": "kyber-client"}),
                _ => unreachable!(),
            };
            let mut report = analyze(strategy, settings, config, &raw);
            report["resources"] = json!({
                "generator": resource_json(&resources),
                "postgres_wal": wal
            });
            update_metrics_from_report(metrics, strategy, &report);
            reports.push(report);
        }
        let top_stop_reason = reports
            .iter()
            .map(|report| report["stop_reason"].as_str().unwrap_or("unknown"))
            .find(|reason| *reason != "completed")
            .unwrap_or("completed")
            .to_string();
        Ok(json!({
            "workload_version": WORKLOAD_VERSION,
            "scenario": config.scenario_json(),
            "stop_reason": top_stop_reason,
            "config": {
                "warmup": config.warmup,
                "updates": config.updates,
                "interval_ms": config.interval_ms,
                "poll_interval_ms": config.poll_interval_ms,
                "timeout_ms": config.timeout_ms,
                "target_rate_hz": config.target_rate_hz(),
                "table": names.table,
                "scenario": config.scenario.map(|size| size.as_str()).unwrap_or("custom"),
                "seed": config.seed,
                "allow_heavy": config.allow_heavy,
                "max_duration_ms": config.max_duration_ms,
                "max_errors": config.max_errors,
                "max_divergences": config.max_divergences,
                "max_backlog": config.max_backlog
            },
            "strategies": reports
        }))
    }
    .await;

    let cleanup_result = cleanup(&setup, &names, wait).await;
    match (workload_result, cleanup_result) {
        (Ok(output), Ok(())) => Ok(output),
        (Err(err), Ok(())) => Err(err),
        (Ok(_), Err(err)) => Err(err),
        (Err(err), Err(cleanup_err)) => Err(format!("{err}; {cleanup_err}")),
    }
}

#[tokio::main]
async fn main() {
    let config = match Config::parse() {
        Ok(config) => config,
        Err(err) => {
            eprintln!("load-lab failed: {err}");
            process::exit(2);
        }
    };
    let scenario_label = config
        .scenario
        .map(ScenarioSize::as_str)
        .unwrap_or("custom");
    let metrics = MetricsStore::new(scenario_label, config.seed, WORKLOAD_VERSION);
    let server = match &config.metrics_addr {
        Some(addr) => match MetricsServer::start(addr, metrics.clone()).await {
            Ok(server) => Some(server),
            Err(err) => {
                eprintln!("load-lab failed: {err}");
                process::exit(1);
            }
        },
        None => None,
    };
    let result = run(&config, &metrics).await;
    metrics.set_active(false);
    let rendered_metrics = metrics.render();
    let metrics_write_result = match &config.metrics_out {
        Some(path) => std::fs::write(path, &rendered_metrics)
            .map_err(|err| format!("write metrics to {path} failed: {err}")),
        None => Ok(()),
    };
    if let Some(server) = server {
        server.abort();
    }
    let result = match (result, metrics_write_result) {
        (Ok(output), Ok(())) => Ok(output),
        (Err(err), Ok(())) => Err(err),
        (Ok(_), Err(err)) => Err(err),
        (Err(err), Err(metrics_err)) => Err(format!("{err}; {metrics_err}")),
    };
    match result {
        Ok(output) => match serde_json::to_string_pretty(&output) {
            Ok(text) => println!("{text}"),
            Err(err) => {
                eprintln!("load-lab failed: encode json: {err}");
                process::exit(1);
            }
        },
        Err(err) => {
            eprintln!("load-lab failed: {err}");
            process::exit(1);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_config() -> Config {
        Config {
            url: DEFAULT_URL.to_string(),
            warmup: 2,
            updates: 3,
            interval_ms: 20,
            poll_interval_ms: 10,
            timeout_ms: 2_000,
            scenario: None,
            seed: DEFAULT_SEED,
            allow_heavy: false,
            max_duration_ms: DEFAULT_MAX_DURATION_MS,
            max_errors: DEFAULT_MAX_ERRORS,
            max_divergences: DEFAULT_MAX_DIVERGENCES,
            max_backlog: DEFAULT_MAX_BACKLOG,
            metrics_addr: None,
            metrics_out: None,
        }
    }

    #[test]
    fn validation_rejects_large_or_empty_limits() {
        let mut config = test_config();
        assert!(config.validate().is_ok());
        config.updates = 0;
        assert!(config.validate().is_err());
        config = test_config();
        config.updates = 10_000;
        assert!(config.validate().is_err());
        config = test_config();
        config.timeout_ms = 50;
        assert!(config.validate().is_err());
        config = test_config();
        config.url.clear();
        assert!(config.validate().is_err());
    }

    #[test]
    fn nearest_rank_percentiles() {
        let sorted = [10, 20, 30, 40, 50, 60, 70, 80, 90, 100];
        assert_eq!(percentile(&sorted, 50), Some(50));
        assert_eq!(percentile(&sorted, 95), Some(100));
        assert_eq!(percentile(&sorted, 99), Some(100));
        assert_eq!(percentile(&[], 50), None);
    }

    #[test]
    fn classify_coalescence_and_final_match() {
        let config = test_config();
        let raw = RawRun {
            writer: WriterReport {
                samples: vec![
                    WriteSample {
                        seq: 3,
                        before_update_ns: 100,
                        after_update_ns: 110,
                    },
                    WriteSample {
                        seq: 4,
                        before_update_ns: 200,
                        after_update_ns: 210,
                    },
                    WriteSample {
                        seq: 5,
                        before_update_ns: 300,
                        after_update_ns: 310,
                    },
                ],
                errors: Vec::new(),
                last_seq: 5,
                max_backlog: 2,
                attempted: 3,
            },
            reader: ReaderReport {
                observations: vec![
                    Observation {
                        value: 4,
                        observed_at_ns: 250,
                    },
                    Observation {
                        value: 5,
                        observed_at_ns: 350,
                    },
                ],
                errors: Vec::new(),
            },
            errors: Vec::new(),
            final_select: Some(5),
            stop_reason: StopReason::Completed,
        };
        let report = analyze("polling", json!({}), &config, &raw);
        assert_eq!(report["counts"]["observed"], 3);
        assert_eq!(report["counts"]["coalesced"], 1);
        assert_eq!(report["final_match"], true);
        assert_eq!(report["divergent"], false);
        assert_eq!(report["summary"]["latency_ns"]["p50"], 50);
        assert_eq!(report["summary"]["backlog"]["final"], 0);
    }

    #[test]
    fn final_select_mismatch_is_divergence() {
        let config = test_config();
        let raw = RawRun {
            writer: WriterReport {
                samples: vec![WriteSample {
                    seq: 3,
                    before_update_ns: 100,
                    after_update_ns: 110,
                }],
                errors: Vec::new(),
                last_seq: 3,
                max_backlog: 1,
                attempted: 1,
            },
            reader: ReaderReport {
                observations: vec![Observation {
                    value: 3,
                    observed_at_ns: 150,
                }],
                errors: Vec::new(),
            },
            errors: Vec::new(),
            final_select: Some(2),
            stop_reason: StopReason::Completed,
        };
        let report = analyze("listen_notify", json!({}), &config, &raw);
        assert_eq!(report["final_match"], false);
        assert_eq!(report["divergent"], true);
        assert_eq!(report["summary"]["backlog"]["final"], 2);
    }

    #[test]
    fn heavy_scenarios_require_allow_heavy() {
        let mut config = test_config();
        config.scenario = Some(ScenarioSize::L);
        assert!(config.validate().is_err());
        config.allow_heavy = true;
        assert!(config.validate().is_ok());
    }
}
