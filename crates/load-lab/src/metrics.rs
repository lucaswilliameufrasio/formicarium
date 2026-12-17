use std::fmt::Write as _;
use std::fs;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

const USER_HZ: f64 = 100.0;
const PAGE_SIZE_BYTES: u64 = 4096;
const SAMPLE_INTERVAL: Duration = Duration::from_millis(50);

#[derive(Clone, Debug, Default)]
pub struct StrategyMetrics {
    pub strategy: String,
    pub offered_rate_hz: f64,
    pub delivered_rate_hz: f64,
    pub observed_rate_hz: f64,
    pub backlog_max: u64,
    pub backlog_final: u64,
    pub latency_p50_s: Option<f64>,
    pub latency_p95_s: Option<f64>,
    pub latency_p99_s: Option<f64>,
    pub generator_cpu_seconds: f64,
    pub generator_cpu_percent: f64,
    pub generator_rss_bytes_peak: u64,
    pub generator_rss_bytes_last: u64,
    pub wal_delta_bytes: i64,
    pub final_match: bool,
    pub divergent: bool,
    pub written: u64,
    pub observed: u64,
    pub coalesced: u64,
    pub unobserved: u64,
    pub errors: u64,
    pub stop_reason: String,
    pub completed: bool,
}

impl StrategyMetrics {
    pub fn new(strategy: &str) -> Self {
        Self {
            strategy: strategy.to_string(),
            stop_reason: "running".to_string(),
            ..Self::default()
        }
    }
}

#[derive(Clone, Debug)]
struct MetricsSnapshot {
    scenario: String,
    seed: u64,
    workload_version: String,
    active: bool,
    strategies: Vec<StrategyMetrics>,
}

#[derive(Clone, Debug)]
pub struct MetricsStore {
    snapshot: Arc<Mutex<MetricsSnapshot>>,
}

impl MetricsStore {
    pub fn new(scenario: &str, seed: u64, workload_version: &str) -> Self {
        Self {
            snapshot: Arc::new(Mutex::new(MetricsSnapshot {
                scenario: scenario.to_string(),
                seed,
                workload_version: workload_version.to_string(),
                active: true,
                strategies: Vec::new(),
            })),
        }
    }

    fn lock(&self) -> MutexGuard<'_, MetricsSnapshot> {
        self.snapshot
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn set_active(&self, active: bool) {
        self.lock().active = active;
    }

    pub fn begin_strategy(&self, strategy: &str) {
        let mut snapshot = self.lock();
        if !snapshot
            .strategies
            .iter()
            .any(|entry| entry.strategy == strategy)
        {
            snapshot.strategies.push(StrategyMetrics::new(strategy));
        }
    }

    pub fn update_strategy(&self, strategy: &str, update: impl FnOnce(&mut StrategyMetrics)) {
        let mut snapshot = self.lock();
        if let Some(entry) = snapshot
            .strategies
            .iter_mut()
            .find(|entry| entry.strategy == strategy)
        {
            update(entry);
        } else {
            let mut entry = StrategyMetrics::new(strategy);
            update(&mut entry);
            snapshot.strategies.push(entry);
        }
    }

    pub fn render(&self) -> String {
        let snapshot = self.lock().clone();
        render_prometheus(&snapshot)
    }
}

fn escape_label(value: &str) -> String {
    let mut escaped = String::with_capacity(value.len());
    for ch in value.chars() {
        match ch {
            '\\' => escaped.push_str("\\\\"),
            '"' => escaped.push_str("\\\""),
            '\n' => escaped.push_str("\\n"),
            other => escaped.push(other),
        }
    }
    escaped
}

fn format_float(value: f64) -> String {
    if value.is_finite() {
        format!("{value:.6}")
    } else {
        "0.000000".to_string()
    }
}

fn push_header(out: &mut String, name: &str, help: &str, kind: &str) {
    let _ = writeln!(out, "# HELP {name} {help}");
    let _ = writeln!(out, "# TYPE {name} {kind}");
}

fn push_sample(out: &mut String, name: &str, labels: &str, value: impl std::fmt::Display) {
    if labels.is_empty() {
        let _ = writeln!(out, "{name} {value}");
    } else {
        let _ = writeln!(out, "{name}{{{labels}}} {value}");
    }
}

type FloatMetric = (&'static str, &'static str, fn(&StrategyMetrics) -> f64);
type IntegerMetric = (&'static str, &'static str, fn(&StrategyMetrics) -> u64);

fn base_labels(entry: &StrategyMetrics, snapshot: &MetricsSnapshot) -> String {
    format!(
        "strategy=\"{}\",scenario=\"{}\",seed=\"{}\"",
        escape_label(&entry.strategy),
        escape_label(&snapshot.scenario),
        snapshot.seed
    )
}

fn render_prometheus(snapshot: &MetricsSnapshot) -> String {
    let mut out = String::new();
    push_header(
        &mut out,
        "load_lab_info",
        "Info about the load-lab run configuration.",
        "gauge",
    );
    push_sample(
        &mut out,
        "load_lab_info",
        &format!(
            "workload_version=\"{}\",scenario=\"{}\",seed=\"{}\"",
            escape_label(&snapshot.workload_version),
            escape_label(&snapshot.scenario),
            snapshot.seed
        ),
        1,
    );

    push_header(
        &mut out,
        "load_lab_run_active",
        "1 while the load-lab run is executing, 0 after it finishes.",
        "gauge",
    );
    push_sample(
        &mut out,
        "load_lab_run_active",
        "",
        if snapshot.active { 1 } else { 0 },
    );

    let metrics: [FloatMetric; 10] = [
        (
            "load_lab_strategy_offered_rate_hz",
            "Offered update rate during the strategy run in updates per second.",
            |m| m.offered_rate_hz,
        ),
        (
            "load_lab_strategy_delivered_rate_hz",
            "Successfully written update rate in updates per second.",
            |m| m.delivered_rate_hz,
        ),
        (
            "load_lab_strategy_observed_rate_hz",
            "Distinct observed update rate in updates per second.",
            |m| m.observed_rate_hz,
        ),
        (
            "load_lab_strategy_generator_cpu_seconds",
            "Generator process CPU time sampled from Linux /proc/self/stat.",
            |m| m.generator_cpu_seconds,
        ),
        (
            "load_lab_strategy_generator_cpu_percent",
            "Generator process CPU percent over the strategy wall time.",
            |m| m.generator_cpu_percent,
        ),
        (
            "load_lab_strategy_generator_rss_bytes_peak",
            "Peak generator process RSS in bytes sampled from Linux /proc/self/statm.",
            |m| m.generator_rss_bytes_peak as f64,
        ),
        (
            "load_lab_strategy_generator_rss_bytes_last",
            "Last generator process RSS sample in bytes from Linux /proc/self/statm.",
            |m| m.generator_rss_bytes_last as f64,
        ),
        (
            "load_lab_strategy_wal_delta_bytes",
            "PostgreSQL WAL delta bytes measured with pg_current_wal_lsn and pg_wal_lsn_diff.",
            |m| m.wal_delta_bytes as f64,
        ),
        (
            "load_lab_strategy_final_match",
            "1 when the final SELECT and final observed state match the expected value.",
            |m| if m.final_match { 1.0 } else { 0.0 },
        ),
        (
            "load_lab_strategy_divergent",
            "1 when any correctness divergence was detected.",
            |m| if m.divergent { 1.0 } else { 0.0 },
        ),
    ];
    for (name, help, value) in metrics {
        push_header(&mut out, name, help, "gauge");
        for entry in &snapshot.strategies {
            push_sample(
                &mut out,
                name,
                &base_labels(entry, snapshot),
                format_float(value(entry)),
            );
        }
    }

    push_header(
        &mut out,
        "load_lab_strategy_completed",
        "1 when the strategy report has been finalized for this run.",
        "gauge",
    );
    for entry in &snapshot.strategies {
        push_sample(
            &mut out,
            "load_lab_strategy_completed",
            &base_labels(entry, snapshot),
            if entry.completed { 1 } else { 0 },
        );
    }

    let integer_metrics: [IntegerMetric; 7] = [
        (
            "load_lab_strategy_backlog_max",
            "Maximum writer-behind-reader version backlog.",
            |m| m.backlog_max,
        ),
        (
            "load_lab_strategy_backlog_final",
            "Final writer-behind-reader version backlog.",
            |m| m.backlog_final,
        ),
        (
            "load_lab_strategy_written_total",
            "Measured updates successfully written.",
            |m| m.written,
        ),
        (
            "load_lab_strategy_observed_total",
            "Measured updates observed by the reader.",
            |m| m.observed,
        ),
        (
            "load_lab_strategy_coalesced_total",
            "Measured updates first observed coalesced into a later value.",
            |m| m.coalesced,
        ),
        (
            "load_lab_strategy_unobserved_total",
            "Measured updates not observed before the strategy stopped.",
            |m| m.unobserved,
        ),
        (
            "load_lab_strategy_errors_total",
            "Errors recorded for the strategy.",
            |m| m.errors,
        ),
    ];
    for (name, help, value) in integer_metrics {
        push_header(&mut out, name, help, "gauge");
        for entry in &snapshot.strategies {
            push_sample(&mut out, name, &base_labels(entry, snapshot), value(entry));
        }
    }

    push_header(
        &mut out,
        "load_lab_strategy_latency_seconds",
        "Update-to-observation latency in seconds by quantile.",
        "gauge",
    );
    for entry in &snapshot.strategies {
        let base = base_labels(entry, snapshot);
        for (quantile, value) in [
            ("0.5", entry.latency_p50_s),
            ("0.95", entry.latency_p95_s),
            ("0.99", entry.latency_p99_s),
        ] {
            if let Some(value) = value {
                push_sample(
                    &mut out,
                    "load_lab_strategy_latency_seconds",
                    &format!("{base},quantile=\"{quantile}\""),
                    format_float(value),
                );
            }
        }
    }

    push_header(
        &mut out,
        "load_lab_strategy_stop_reason_info",
        "Info metric carrying the strategy stop reason label.",
        "gauge",
    );
    for entry in &snapshot.strategies {
        push_sample(
            &mut out,
            "load_lab_strategy_stop_reason_info",
            &format!(
                "{},reason=\"{}\"",
                base_labels(entry, snapshot),
                escape_label(&entry.stop_reason)
            ),
            1,
        );
    }
    out
}

#[derive(Clone, Copy, Debug)]
struct ProcSample {
    cpu_ticks: u64,
    rss_bytes: u64,
}

fn parse_proc_stat(text: &str) -> Result<u64, String> {
    let close = text
        .rfind(')')
        .ok_or_else(|| "malformed /proc/self/stat: missing ')'".to_string())?;
    let fields: Vec<&str> = text[close + 1..].split_whitespace().collect();
    let utime = fields
        .get(11)
        .ok_or_else(|| "malformed /proc/self/stat: missing utime".to_string())?
        .parse::<u64>()
        .map_err(|err| format!("malformed /proc/self/stat utime: {err}"))?;
    let stime = fields
        .get(12)
        .ok_or_else(|| "malformed /proc/self/stat: missing stime".to_string())?
        .parse::<u64>()
        .map_err(|err| format!("malformed /proc/self/stat stime: {err}"))?;
    Ok(utime.saturating_add(stime))
}

fn parse_proc_statm(text: &str) -> Result<u64, String> {
    let resident_pages = text
        .split_whitespace()
        .nth(1)
        .ok_or_else(|| "malformed /proc/self/statm: missing resident field".to_string())?
        .parse::<u64>()
        .map_err(|err| format!("malformed /proc/self/statm resident: {err}"))?;
    Ok(resident_pages.saturating_mul(PAGE_SIZE_BYTES))
}

fn read_proc_sample() -> Result<ProcSample, String> {
    let stat = fs::read_to_string("/proc/self/stat")
        .map_err(|err| format!("read /proc/self/stat failed: {err}"))?;
    let statm = fs::read_to_string("/proc/self/statm")
        .map_err(|err| format!("read /proc/self/statm failed: {err}"))?;
    Ok(ProcSample {
        cpu_ticks: parse_proc_stat(&stat)?,
        rss_bytes: parse_proc_statm(&statm)?,
    })
}

#[derive(Clone, Debug, Default)]
pub struct ResourceSnapshot {
    pub cpu_seconds: f64,
    pub cpu_percent: f64,
    pub rss_bytes_peak: u64,
    pub rss_bytes_last: u64,
    pub samples: u64,
    pub wall_seconds: f64,
    pub error: Option<String>,
}

#[derive(Debug)]
struct ResourceAccumulator {
    start_ticks: u64,
    last_ticks: u64,
    start_wall: Instant,
    last_wall: Instant,
    samples: u64,
    rss_peak: u64,
    rss_last: u64,
    error: Option<String>,
}

impl ResourceAccumulator {
    fn new() -> Self {
        let now = Instant::now();
        match read_proc_sample() {
            Ok(sample) => Self {
                start_ticks: sample.cpu_ticks,
                last_ticks: sample.cpu_ticks,
                start_wall: now,
                last_wall: now,
                samples: 1,
                rss_peak: sample.rss_bytes,
                rss_last: sample.rss_bytes,
                error: None,
            },
            Err(err) => Self {
                start_ticks: 0,
                last_ticks: 0,
                start_wall: now,
                last_wall: now,
                samples: 0,
                rss_peak: 0,
                rss_last: 0,
                error: Some(err),
            },
        }
    }

    fn sample(&mut self) {
        let now = Instant::now();
        match read_proc_sample() {
            Ok(sample) => {
                if self.samples == 0 {
                    self.start_ticks = sample.cpu_ticks;
                    self.start_wall = now;
                }
                self.last_ticks = sample.cpu_ticks;
                self.last_wall = now;
                self.samples = self.samples.saturating_add(1);
                self.rss_peak = self.rss_peak.max(sample.rss_bytes);
                self.rss_last = sample.rss_bytes;
                self.error = None;
            }
            Err(err) => {
                self.error = Some(err);
            }
        }
    }

    fn snapshot(&self) -> ResourceSnapshot {
        let wall_seconds = self
            .last_wall
            .saturating_duration_since(self.start_wall)
            .as_secs_f64();
        let cpu_seconds = self.last_ticks.saturating_sub(self.start_ticks) as f64 / USER_HZ;
        let cpu_percent = if wall_seconds > 0.0 {
            cpu_seconds / wall_seconds * 100.0
        } else {
            0.0
        };
        ResourceSnapshot {
            cpu_seconds,
            cpu_percent,
            rss_bytes_peak: self.rss_peak,
            rss_bytes_last: self.rss_last,
            samples: self.samples,
            wall_seconds,
            error: self.error.clone(),
        }
    }
}

pub struct ResourceSampler {
    accumulator: Arc<Mutex<ResourceAccumulator>>,
    done: Arc<AtomicBool>,
    handle: Option<JoinHandle<()>>,
}

impl ResourceSampler {
    pub fn start() -> Self {
        let accumulator = Arc::new(Mutex::new(ResourceAccumulator::new()));
        let done = Arc::new(AtomicBool::new(false));
        let task_accumulator = Arc::clone(&accumulator);
        let task_done = Arc::clone(&done);
        let handle = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(SAMPLE_INTERVAL);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                ticker.tick().await;
                if task_done.load(Ordering::Relaxed) {
                    break;
                }
                let mut guard = task_accumulator
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                guard.sample();
            }
        });
        Self {
            accumulator,
            done,
            handle: Some(handle),
        }
    }

    pub async fn finish(mut self) -> ResourceSnapshot {
        self.done.store(true, Ordering::Relaxed);
        if let Some(handle) = self.handle.take() {
            let _ = handle.await;
        }
        let mut guard = self
            .accumulator
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.sample();
        guard.snapshot()
    }
}

pub struct MetricsServer {
    handle: JoinHandle<()>,
}

impl MetricsServer {
    pub async fn start(addr: &str, store: MetricsStore) -> Result<Self, String> {
        let listener = TcpListener::bind(addr)
            .await
            .map_err(|err| format!("metrics bind {addr} failed: {err}"))?;
        let handle = tokio::spawn(async move {
            loop {
                match listener.accept().await {
                    Ok((stream, _peer)) => {
                        let store = store.clone();
                        tokio::spawn(handle_connection(stream, store));
                    }
                    Err(_) => {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                }
            }
        });
        Ok(Self { handle })
    }

    pub fn abort(&self) {
        self.handle.abort();
    }
}

async fn handle_connection(mut stream: TcpStream, store: MetricsStore) {
    let mut buffer = [0_u8; 2048];
    let read = tokio::time::timeout(Duration::from_secs(2), stream.read(&mut buffer)).await;
    let Ok(Ok(bytes)) = read else {
        return;
    };
    let request = String::from_utf8_lossy(&buffer[..bytes]);
    let first_line = request.lines().next().unwrap_or("");
    let mut parts = first_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let target = parts.next().unwrap_or("");
    let path = target.split('?').next().unwrap_or(target);
    let response = if method.eq_ignore_ascii_case("GET") && path == "/metrics" {
        let body = store.render();
        format!(
            "HTTP/1.1 200 OK\r\nContent-Type: text/plain; version=0.0.4; charset=utf-8\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
    } else {
        let body = "not found\n";
        format!(
            "HTTP/1.1 404 Not Found\r\nContent-Type: text/plain; charset=utf-8\r\nConnection: close\r\nContent-Length: {}\r\n\r\n{body}",
            body.len()
        )
    };
    let _ = tokio::time::timeout(
        Duration::from_secs(2),
        stream.write_all(response.as_bytes()),
    )
    .await;
    let _ = stream.shutdown().await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_proc_formats() {
        let stat = "1234 (load lab) S 1 2 3 4 5 6 7 8 9 10 11 12 34 56 0 0";
        assert_eq!(parse_proc_stat(stat), Ok(23));
        let statm = "1000 250 100 0 0 0 0";
        assert_eq!(parse_proc_statm(statm), Ok(250 * PAGE_SIZE_BYTES));
    }

    #[test]
    fn renders_exposition_with_labels_and_escaping() {
        let store = MetricsStore::new("XS", 42, "v1");
        store.begin_strategy("polling");
        store.update_strategy("polling", |entry| {
            entry.offered_rate_hz = 12.5;
            entry.final_match = true;
            entry.stop_reason = "completed".to_string();
            entry.completed = true;
        });
        store.set_active(false);
        let text = store.render();
        assert!(text.contains(
            "load_lab_strategy_offered_rate_hz{strategy=\"polling\",scenario=\"XS\",seed=\"42\"} 12.500000"
        ));
        assert!(text.contains("load_lab_run_active 0"));
        assert!(text.contains(
            "load_lab_strategy_stop_reason_info{strategy=\"polling\",scenario=\"XS\",seed=\"42\",reason=\"completed\"} 1"
        ));
    }
}
