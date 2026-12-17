use std::process;

use serde_json::{Value, json};
use sync_lab::{ScenarioConfig, ScenarioKind, TRACE_VERSION, run_scenario};

const DEFAULT_URL: &str = "postgres://postgres:local-demo@127.0.0.1:55481/lab";

fn next_value(args: &mut impl Iterator<Item = String>, flag: &str) -> Result<String, String> {
    args.next()
        .ok_or_else(|| format!("missing value for {flag}"))
}

fn parse_u64(value: &str, flag: &str) -> Result<u64, String> {
    value
        .parse::<u64>()
        .map_err(|_| format!("{flag} expects a non-negative integer; got {value:?}"))
}

fn help() {
    println!(
        "sync-lab — compare five synchronization strategies under one deterministic trace

USAGE:
  sync-lab [OPTIONS]

OPTIONS:
  --url URL                PostgreSQL URL (default: {DEFAULT_URL})
  --scenario NAME          sparse | hotspot | complex | slow_reader | recovery | all (default: sparse)
  --seed N                 deterministic trace seed (default: 7)
  --updates N              trace updates (default: 24; min 4 for recovery)
  --interval-ms N          nominal write interval in ms (default: 8)
  --poll-interval-ms N     polling reader interval in ms (default: 10)
  --slow-delay-ms N        slow viewer processing delay in ms (default: 55)
  --queue-capacity N       bounded per-viewer mailbox capacity (default: 4)
  --timeout-ms N           per-strategy convergence timeout in ms (default: 8000)
  -h, --help               print this help

OUTPUT:
  A single JSON document on stdout; diagnostics on stderr."
    );
}

fn main() {
    if let Err(error) = run() {
        eprintln!("sync-lab: {error}");
        process::exit(1);
    }
}

fn run() -> Result<(), String> {
    let mut url = DEFAULT_URL.to_string();
    let mut scenario = "sparse".to_string();
    let mut seed = 7u64;
    let mut updates = 24u64;
    let mut interval_ms = 8u64;
    let mut poll_interval_ms = 10u64;
    let mut slow_delay_ms = 55u64;
    let mut queue_capacity = 4usize;
    let mut timeout_ms = 8000u64;

    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "-h" | "--help" => {
                help();
                return Ok(());
            }
            "--url" => url = next_value(&mut args, "--url")?,
            "--scenario" => scenario = next_value(&mut args, "--scenario")?,
            "--seed" => seed = parse_u64(&next_value(&mut args, "--seed")?, "--seed")?,
            "--updates" => updates = parse_u64(&next_value(&mut args, "--updates")?, "--updates")?,
            "--interval-ms" => {
                interval_ms = parse_u64(&next_value(&mut args, "--interval-ms")?, "--interval-ms")?
            }
            "--poll-interval-ms" => {
                poll_interval_ms = parse_u64(
                    &next_value(&mut args, "--poll-interval-ms")?,
                    "--poll-interval-ms",
                )?
            }
            "--slow-delay-ms" => {
                slow_delay_ms = parse_u64(
                    &next_value(&mut args, "--slow-delay-ms")?,
                    "--slow-delay-ms",
                )?
            }
            "--queue-capacity" => {
                let value = parse_u64(
                    &next_value(&mut args, "--queue-capacity")?,
                    "--queue-capacity",
                )?;
                queue_capacity = usize::try_from(value)
                    .map_err(|_| "--queue-capacity is too large".to_string())?;
            }
            "--timeout-ms" => {
                timeout_ms = parse_u64(&next_value(&mut args, "--timeout-ms")?, "--timeout-ms")?
            }
            other => return Err(format!("unknown argument: {other} (try --help)")),
        }
    }

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|error| format!("tokio runtime: {error}"))?;

    if scenario.eq_ignore_ascii_case("all") {
        let mut reports = Vec::new();
        for kind in ScenarioKind::ALL {
            let cfg = ScenarioConfig {
                url: url.clone(),
                kind,
                seed,
                updates,
                interval_ms,
                poll_interval_ms,
                slow_delay_ms,
                queue_capacity,
                timeout_ms,
            };
            reports.push(
                runtime
                    .block_on(run_scenario(cfg))
                    .map_err(|error| format!("{}: {error}", kind.as_str()))?,
            );
        }
        let all_converged = reports
            .iter()
            .all(|report| report["all_converged"].as_bool() == Some(true));
        let all_correct = reports
            .iter()
            .all(|report| report["all_correct"].as_bool() == Some(true));
        let out = json!({
            "trace_version": TRACE_VERSION,
            "reports": reports,
            "all_converged": all_converged,
            "all_correct": all_correct,
        });
        print_json(&out)?;
        if !all_correct {
            return Err("one or more strategies did not converge correctly".to_string());
        }
    } else {
        let kind = ScenarioKind::parse(&scenario)?;
        let cfg = ScenarioConfig {
            url,
            kind,
            seed,
            updates,
            interval_ms,
            poll_interval_ms,
            slow_delay_ms,
            queue_capacity,
            timeout_ms,
        };
        let report = runtime
            .block_on(run_scenario(cfg))
            .map_err(|error| format!("{error}"))?;
        print_json(&report)?;
        if report["all_correct"].as_bool() != Some(true) {
            return Err("one or more strategies did not converge correctly".to_string());
        }
    }
    Ok(())
}

fn print_json(value: &Value) -> Result<(), String> {
    let text = serde_json::to_string_pretty(value)
        .map_err(|error| format!("serialize report: {error}"))?;
    println!("{text}");
    Ok(())
}
