use std::process;

use server::{PlayerConfig, SessionConfig, serve};
use tokio::net::TcpListener;

fn next_value(args: &mut impl Iterator<Item = String>, flag: &str) -> Result<String, String> {
    args.next()
        .ok_or_else(|| format!("{flag} requires a value"))
}

fn parse_args() -> Result<(String, SessionConfig), String> {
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
                     WebSocket: /ws?role=player&id=1, /ws?role=player&id=2 or /ws?role=spectator"
                );
                process::exit(0);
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
    Ok((addr, config))
}

#[tokio::main]
async fn main() {
    let (addr, config) = match parse_args() {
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
    println!("listening on ws://{local}/ws?role=player&id=1");
    if let Err(error) = serve(listener, config).await {
        eprintln!("formicarium-server: {error}");
        process::exit(1);
    }
}
