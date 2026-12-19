use std::process;

use server::{PlayerConfig, SessionConfig, durable_application};
use tokio::net::TcpListener;

fn next_value(args: &mut impl Iterator<Item = String>, flag: &str) -> Result<String, String> {
    args.next()
        .ok_or_else(|| format!("{flag} requires a value"))
}

fn parse_args() -> Result<(String, SessionConfig, bool), String> {
    let mut demo = false;
    let mut addr = "127.0.0.1:8080".to_string();
    let mut config = SessionConfig::default();
    let mut bots = false;
    let mut bot_interval_ms: Option<u64> = None;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "-h" | "--help" => {
                println!(
                    "formicarium-server [--addr HOST:PORT] [--seed N] [--regions N] [--bots] [--bot-interval-ms N]\n\
                     [--demo] [--tick-interval-ms N] (default: invite-only)"
                );
                process::exit(0);
            }
            "--demo" => demo = true,
            "--tick-interval-ms" => {
                config.tick_interval_ms = Some(
                    next_value(&mut args, &arg)?
                        .parse()
                        .map_err(|_| "invalid tick interval")?,
                )
            }
            "--addr" => addr = next_value(&mut args, &arg)?,
            "--seed" => {
                config.seed = next_value(&mut args, &arg)?
                    .parse()
                    .map_err(|_| "--seed must be an unsigned integer".to_string())?;
            }
            "--regions" => {
                config.regions = next_value(&mut args, &arg)?
                    .parse()
                    .map_err(|_| "--regions must be an unsigned integer".to_string())?;
            }
            "--bots" => bots = true,
            "--bot-interval-ms" => {
                bots = true;
                bot_interval_ms =
                    Some(next_value(&mut args, &arg)?.parse().map_err(|_| {
                        "--bot-interval-ms must be an unsigned integer".to_string()
                    })?);
            }
            other => return Err(format!("unknown argument: {other}")),
        }
    }
    config.players = vec![
        PlayerConfig {
            id: 1,
            stockpile: 5000,
        },
        PlayerConfig {
            id: 2,
            stockpile: 4500,
        },
    ];
    if bots {
        config.bots = vec![
            PlayerConfig {
                id: 3,
                stockpile: 3000,
            },
            PlayerConfig {
                id: 4,
                stockpile: 3500,
            },
        ];
        config.bot_interval_ms = Some(bot_interval_ms.unwrap_or(250));
    }
    Ok((addr, config, demo))
}

#[tokio::main]
async fn main() {
    let (addr, config, demo) = match parse_args() {
        Ok(value) => value,
        Err(error) => {
            eprintln!("formicarium-server: {error}");
            process::exit(2);
        }
    };
    let listener = match TcpListener::bind(&addr).await {
        Ok(listener) => listener,
        Err(error) => {
            eprintln!("formicarium-server: bind {addr} failed: {error}");
            process::exit(1);
        }
    };
    let local = listener
        .local_addr()
        .unwrap_or_else(|_| addr.parse().unwrap());
    if demo && !local.ip().is_loopback() {
        eprintln!("demo requires loopback");
        process::exit(2);
    }
    let url = std::env::var("FORMICARIUM_DATABASE_URL").ok();
    let (app, shutdown) = durable_application(config, demo, url.as_deref())
        .await
        .unwrap_or_else(|e| {
            eprintln!("{e}");
            process::exit(1)
        });
    println!("listening on {local}");
    tokio::select! {
        result = axum::serve(server::low_latency(listener), app) => {
            if let Err(error) = result {
                eprintln!("formicarium-server: {error}");
                process::exit(1);
            }
        }
        () = terminate() => {
            // Checkpoint durable rooms so the next start replays few events.
            let failed = shutdown.checkpoint_all().await;
            if !failed.is_empty() {
                eprintln!("formicarium-server: checkpoint failed for {} room(s)", failed.len());
                process::exit(1);
            }
        }
    }
}

async fn terminate() {
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        .expect("SIGTERM handler");
    tokio::select! {
        _ = term.recv() => {}
        _ = tokio::signal::ctrl_c() => {}
    }
}
