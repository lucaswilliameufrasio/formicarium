use simulation::{Action, Command, Config, Engine, Job, Log, replay};
use std::time::Instant;

fn main() {
    let ticks: u64 = std::env::args()
        .nth(1)
        .map_or(Ok(100_000), |s| s.parse())
        .expect("expected an integer tick count");
    assert!((1..=500_000).contains(&ticks), "expected 1..=500000 ticks");
    let mut engine = Engine::new(Config {
        seed: 0x5eed_0002,
        starting_food: 100,
        starting_wood: 0,
        starting_workers: 8,
    })
    .expect("valid config");

    for tick in 0..ticks {
        if tick < 8 {
            engine
                .submit(Command {
                    tick,
                    actor: tick + 1,
                    action: Action::SetJob {
                        worker: tick as u32,
                        job: if tick % 2 == 0 {
                            Job::Gatherer
                        } else {
                            Job::Lumberjack
                        },
                    },
                })
                .expect("job submission failed");
        }
        if tick % 500 == 0 && tick > 0 {
            engine
                .submit(Command {
                    tick,
                    actor: 1000,
                    action: Action::TrainWorker,
                })
                .expect("training submission failed");
        }
    }

    let mut failures: u64 = 0;
    let start = Instant::now();
    for _ in 0..ticks {
        if let Err(error) = engine.step() {
            eprintln!("step failed: {error}");
            failures += 1;
            break;
        }
    }
    let elapsed = start.elapsed();
    let ticks_per_sec = engine.state().tick as f64 / elapsed.as_secs_f64();

    let text = engine.log().to_text();
    let parsed = match Log::from_text(&text) {
        Ok(log) => log,
        Err(err) => {
            eprintln!("log parse failed: {err}");
            std::process::exit(1);
        }
    };
    let replay_ok = match replay(&parsed) {
        Ok(report) => report.root_hash == engine.log().root_hash,
        Err(err) => {
            eprintln!("replay failed: {err}");
            false
        }
    };
    if !replay_ok {
        failures += 1;
    }

    println!("ticks: {ticks}");
    println!("elapsed_ms: {:.3}", elapsed.as_secs_f64() * 1000.0);
    println!("ticks_per_sec: {ticks_per_sec:.0}");
    println!("failures: {failures}");
    println!("final_tick: {}", engine.state().tick);
    println!("final_food: {}", engine.state().food);
    println!("final_wood: {}", engine.state().wood);
    println!("workers: {}", engine.state().jobs.len());
    println!("root_hash: {}", engine.log().root_hash);
    println!("replay_ok: {replay_ok}");
    println!("log_bytes: {}", text.len());
    if failures != 0 {
        std::process::exit(1);
    }
}
