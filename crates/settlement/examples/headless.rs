use settlement::{Config, run_simulation};

fn main() {
    let ticks: u64 = std::env::args()
        .nth(1)
        .map_or(Ok(20), |value| value.parse())
        .expect("expected an integer tick count");
    assert!(ticks <= 1_000_000, "expected at most 1,000,000 ticks");

    let (state, log) = run_simulation(Config::default(), ticks).expect("simulation failed");
    let state_text = state.to_canonical();
    let log_text = log.to_canonical();
    let parsed_state = settlement::State::from_canonical(&state_text).expect("state parse failed");
    let parsed_log = settlement::Log::from_canonical(&log_text).expect("log parse failed");
    assert_eq!(parsed_state, state);
    assert_eq!(parsed_log, log);

    let report = parsed_log
        .verify_against(&parsed_state)
        .expect("replay failed");
    let summary = &report.summary;
    println!("tick: {}", summary.tick);
    for settlement in &summary.settlements {
        println!(
            "settlement {}: population={} food={} wood={} production=[{},{}] consumption=[{},{}]",
            settlement.settlement,
            settlement.population,
            settlement.stocks[0],
            settlement.stocks[1],
            settlement.production[0],
            settlement.production[1],
            settlement.consumption[0],
            settlement.consumption[1]
        );
    }
    println!(
        "total: population={} food={} wood={} production=[{},{}] consumption=[{},{}]",
        summary.total_population,
        summary.total_stocks[0],
        summary.total_stocks[1],
        summary.total_production[0],
        summary.total_production[1],
        summary.total_consumption[0],
        summary.total_consumption[1]
    );
    println!(
        "state_checksum: {}",
        state_text.lines().last().unwrap_or_default()
    );
    println!(
        "log_checksum: {}",
        log_text.lines().last().unwrap_or_default()
    );
    println!("replay_ok: true");
}
