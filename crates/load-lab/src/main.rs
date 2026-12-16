use std::future::poll_fn;
use std::process;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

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
const WAIT_SLICE: Duration = Duration::from_millis(50);

#[derive(Clone, Debug)]
struct Config {
    url: String,
    warmup: u64,
    updates: u64,
    interval_ms: u64,
    poll_interval_ms: u64,
    timeout_ms: u64,
}

impl Config {
    fn parse() -> Result<Self, String> {
        let mut config = Self {
            url: DEFAULT_URL.to_string(),
            warmup: DEFAULT_WARMUP,
            updates: DEFAULT_UPDATES,
            interval_ms: DEFAULT_INTERVAL_MS,
            poll_interval_ms: DEFAULT_POLL_INTERVAL_MS,
            timeout_ms: DEFAULT_TIMEOUT_MS,
        };
        let mut args = std::env::args().skip(1);
        while let Some(arg) = args.next() {
            match arg.as_str() {
                "-h" | "--help" => {
                    print_help();
                    process::exit(0);
                }
                "--url" => config.url = next_value(&mut args, &arg)?,
                "--warmup" => config.warmup = parse_number(&mut args, &arg)?,
                "--updates" => config.updates = parse_number(&mut args, &arg)?,
                "--interval-ms" => config.interval_ms = parse_number(&mut args, &arg)?,
                "--poll-interval-ms" => config.poll_interval_ms = parse_number(&mut args, &arg)?,
                "--timeout-ms" => config.timeout_ms = parse_number(&mut args, &arg)?,
                other => return Err(format!("unknown argument: {other}")),
            }
        }
        config.validate()?;
        Ok(config)
    }

    fn validate(&self) -> Result<(), String> {
        if self.url.trim().is_empty() {
            return Err("--url must not be empty".to_string());
        }
        if self.warmup > 1_000 {
            return Err("--warmup must be <= 1000".to_string());
        }
        if !(1..=1_000).contains(&self.updates) {
            return Err("--updates must be between 1 and 1000".to_string());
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
        Ok(())
    }

    fn final_seq(&self) -> u64 {
        self.warmup + self.updates
    }

    fn target_rate_hz(&self) -> f64 {
        1_000.0 / self.interval_ms as f64
    }

    fn overall_budget(&self) -> Duration {
        let workload_ms = self.interval_ms.saturating_mul(self.warmup + self.updates);
        Duration::from_millis(workload_ms)
            + Duration::from_millis(self.timeout_ms.saturating_mul(2))
            + Duration::from_millis(500)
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
         Defaults: url={DEFAULT_URL} warmup={DEFAULT_WARMUP} updates={DEFAULT_UPDATES} \
         interval-ms={DEFAULT_INTERVAL_MS} poll-interval-ms={DEFAULT_POLL_INTERVAL_MS} \
         timeout-ms={DEFAULT_TIMEOUT_MS}"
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

#[derive(Default)]
struct Shared {
    last_observed: AtomicI64,
    max_backlog: AtomicI64,
    failed: AtomicBool,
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

async fn sleep_until(target: Instant) {
    if let Some(remaining) = target.checked_duration_since(Instant::now()) {
        tokio::time::sleep(remaining).await;
    }
}

fn observe(
    shared: &Shared,
    observations: &mut Vec<Observation>,
    value: i64,
    origin: Instant,
    warmup: u64,
) {
    let now = elapsed_ns(origin);
    shared.last_observed.fetch_max(value, Ordering::Relaxed);
    if value > 0 && value as u64 > warmup {
        observations.push(Observation {
            value,
            observed_at_ns: now,
        });
    }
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
            shared.failed.store(true, Ordering::Relaxed);
            return report;
        }
    };
    let interval = Duration::from_millis(config.interval_ms);
    let warmup_start = Instant::now();
    for index in 0..config.warmup {
        let seq = index + 1;
        sleep_until(warmup_start + interval * index as u32).await;
        if let Err(err) = execute_update(client, &stmt, seq as i64, wait).await {
            report
                .errors
                .push(format!("warmup update {seq} failed: {err}"));
            shared.failed.store(true, Ordering::Relaxed);
            return report;
        }
    }
    if config.warmup > 0 {
        let deadline = Instant::now() + wait;
        while shared.last_observed.load(Ordering::Relaxed) < config.warmup as i64 {
            if Instant::now() >= deadline {
                report
                    .errors
                    .push("timed out waiting for warmup observation".to_string());
                shared.failed.store(true, Ordering::Relaxed);
                return report;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
    let measure_start = Instant::now();
    for index in 0..config.updates {
        let seq = config.warmup + index + 1;
        sleep_until(measure_start + interval * index as u32).await;
        let before = elapsed_ns(origin);
        match execute_update(client, &stmt, seq as i64, wait).await {
            Ok(()) => {
                let after = elapsed_ns(origin);
                report.samples.push(WriteSample {
                    seq,
                    before_update_ns: before,
                    after_update_ns: after,
                });
                report.last_seq = seq;
                let observed = shared.last_observed.load(Ordering::Relaxed);
                let backlog = (seq as i64 - observed).max(0);
                shared.max_backlog.fetch_max(backlog, Ordering::Relaxed);
            }
            Err(err) => {
                report.errors.push(format!("update {seq} failed: {err}"));
                shared.failed.store(true, Ordering::Relaxed);
                break;
            }
        }
    }
    report.max_backlog = shared.max_backlog.load(Ordering::Relaxed) as u64;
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
    loop {
        if shared.failed.load(Ordering::Relaxed) {
            break;
        }
        match query_select(client, stmt, wait).await {
            Ok(value) => {
                observe(
                    shared,
                    &mut report.observations,
                    value,
                    origin,
                    config.warmup,
                );
                if value >= final_seq {
                    break;
                }
            }
            Err(err) => {
                report.errors.push(err);
                break;
            }
        }
        tokio::time::sleep(interval).await;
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
    loop {
        if shared.failed.load(Ordering::Relaxed) {
            break;
        }
        match timeout(WAIT_SLICE, notifications.recv()).await {
            Ok(Some(_notification)) => match query_select(client, stmt, wait).await {
                Ok(value) => {
                    observe(
                        shared,
                        &mut report.observations,
                        value,
                        origin,
                        config.warmup,
                    );
                    if value >= final_seq {
                        break;
                    }
                }
                Err(err) => {
                    report.errors.push(err);
                    break;
                }
            },
            Ok(None) => {
                report.errors.push("notification stream ended".to_string());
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
    loop {
        if shared.failed.load(Ordering::Relaxed) {
            break;
        }
        match timeout(WAIT_SLICE, subscription.next()).await {
            Ok(Some(Ok(delivery))) => match snapshot_value(&delivery.snapshot) {
                Ok(value) => {
                    observe(
                        shared,
                        &mut report.observations,
                        value,
                        origin,
                        config.warmup,
                    );
                    if value >= final_seq {
                        break;
                    }
                }
                Err(err) => {
                    report.errors.push(err);
                    break;
                }
            },
            Ok(Some(Err(err))) => {
                report.errors.push(format!("kyber delivery failed: {err}"));
                break;
            }
            Ok(None) => {
                report
                    .errors
                    .push("kyber subscription stream ended".to_string());
                break;
            }
            Err(_) => {}
        }
    }
    report
}

async fn run_polling(config: &Config, table: &str) -> RawRun {
    let mut raw = RawRun::default();
    let shared = Shared::default();
    let origin = Instant::now();
    let wait = Duration::from_millis(config.timeout_ms);
    let writer_client = match connect(&config.url).await {
        Ok(client) => client,
        Err(err) => {
            raw.errors.push(format!("writer {err}"));
            return raw;
        }
    };
    let reader_client = match connect(&config.url).await {
        Ok(client) => client,
        Err(err) => {
            raw.errors.push(format!("reader {err}"));
            return raw;
        }
    };
    let sql = format!("select value from {table} where id = 1");
    let stmt = match prepare_with_timeout(&reader_client, &sql, wait).await {
        Ok(stmt) => stmt,
        Err(err) => {
            raw.errors.push(err);
            return raw;
        }
    };
    match timeout(config.overall_budget(), async {
        tokio::join!(
            run_writer(&writer_client, table, config, &shared, origin),
            run_polling_reader(&reader_client, &stmt, config, &shared, origin)
        )
    })
    .await
    {
        Ok((writer, reader)) => {
            raw.writer = writer;
            raw.reader = reader;
        }
        Err(_) => raw.errors.push("polling strategy timed out".to_string()),
    }
    raw
}

async fn run_listen_notify(config: &Config, names: &Names) -> RawRun {
    let mut raw = RawRun::default();
    let shared = Shared::default();
    let origin = Instant::now();
    let wait = Duration::from_millis(config.timeout_ms);
    let writer_client = match connect(&config.url).await {
        Ok(client) => client,
        Err(err) => {
            raw.errors.push(format!("writer {err}"));
            return raw;
        }
    };
    let (listener_client, mut connection) = match tokio_postgres::connect(&config.url, NoTls).await
    {
        Ok(pair) => pair,
        Err(err) => {
            raw.errors.push(format!("listener connect failed: {err}"));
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
        return raw;
    }
    let sql = format!("select value from {} where id = 1", names.table);
    let stmt = match prepare_with_timeout(&listener_client, &sql, wait).await {
        Ok(stmt) => stmt,
        Err(err) => {
            raw.errors.push(err);
            return raw;
        }
    };
    match timeout(config.overall_budget(), async {
        tokio::join!(
            run_writer(&writer_client, &names.table, config, &shared, origin),
            run_listen_reader(
                &listener_client,
                &mut notify_rx,
                &stmt,
                config,
                &shared,
                origin
            )
        )
    })
    .await
    {
        Ok((writer, reader)) => {
            raw.writer = writer;
            raw.reader = reader;
        }
        Err(_) => raw
            .errors
            .push("listen_notify strategy timed out".to_string()),
    }
    raw
}

async fn run_kyber(config: &Config, table: &str) -> RawRun {
    let mut raw = RawRun::default();
    let shared = Shared::default();
    let origin = Instant::now();
    let writer_client = match connect(&config.url).await {
        Ok(client) => client,
        Err(err) => {
            raw.errors.push(format!("writer {err}"));
            return raw;
        }
    };
    let live = match LiveClient::connect(&config.url).await {
        Ok(client) => client,
        Err(err) => {
            raw.errors.push(format!("kyber connect failed: {err}"));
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
            return raw;
        }
    };
    match snapshot_value(subscription.initial_snapshot()) {
        Ok(0) => {}
        Ok(value) => {
            raw.errors
                .push(format!("unexpected initial snapshot value {value}"));
            let _ = subscription.unsubscribe().await;
            let _ = live.close().await;
            return raw;
        }
        Err(err) => {
            raw.errors.push(err);
            let _ = subscription.unsubscribe().await;
            let _ = live.close().await;
            return raw;
        }
    }
    match timeout(config.overall_budget(), async {
        tokio::join!(
            run_writer(&writer_client, table, config, &shared, origin),
            run_kyber_reader(&mut subscription, config, &shared, origin)
        )
    })
    .await
    {
        Ok((writer, reader)) => {
            raw.writer = writer;
            raw.reader = reader;
        }
        Err(_) => raw
            .errors
            .push("kyber_client strategy timed out".to_string()),
    }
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
    let (written_rate_hz, observed_rate_hz) = if span_ns > 0 {
        (
            written_count as f64 * 1e9 / span_ns as f64,
            observed_updates as f64 * 1e9 / span_ns as f64,
        )
    } else {
        (0.0, 0.0)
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
        "workload": {
            "warmup": config.warmup,
            "updates": config.updates,
            "interval_ms": config.interval_ms,
            "target_rate_hz": config.target_rate_hz(),
            "timeout_ms": config.timeout_ms
        },
        "counts": {
            "written": written_count,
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

async fn run(config: &Config) -> Result<Value, String> {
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
            let mut raw = match strategy {
                "polling" => run_polling(config, &names.table).await,
                "listen_notify" => run_listen_notify(config, &names).await,
                "kyber_client" => run_kyber(config, &names.table).await,
                _ => unreachable!(),
            };
            match query_select(&setup, &select_stmt, wait).await {
                Ok(value) => raw.final_select = Some(value),
                Err(err) => raw.errors.push(format!("final select failed: {err}")),
            }
            let settings = match strategy {
                "polling" => json!({"poll_interval_ms": config.poll_interval_ms}),
                "listen_notify" => json!({"mechanism": "LISTEN/NOTIFY then SELECT"}),
                "kyber_client" => json!({"crate": "kyber-client"}),
                _ => unreachable!(),
            };
            reports.push(analyze(strategy, settings, config, &raw));
        }
        Ok(json!({
            "workload_version": WORKLOAD_VERSION,
            "config": {
                "warmup": config.warmup,
                "updates": config.updates,
                "interval_ms": config.interval_ms,
                "poll_interval_ms": config.poll_interval_ms,
                "timeout_ms": config.timeout_ms,
                "target_rate_hz": config.target_rate_hz(),
                "table": names.table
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
    match run(&config).await {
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
        };
        let report = analyze("listen_notify", json!({}), &config, &raw);
        assert_eq!(report["final_match"], false);
        assert_eq!(report["divergent"], true);
        assert_eq!(report["summary"]["backlog"]["final"], 2);
    }
}
