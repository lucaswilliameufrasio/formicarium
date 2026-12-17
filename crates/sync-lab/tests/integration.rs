use std::env;

use sync_lab::{ScenarioConfig, ScenarioKind, run_scenario};

const DEFAULT_URL: &str = "postgres://postgres:local-demo@127.0.0.1:55481/lab";

fn config(kind: ScenarioKind) -> ScenarioConfig {
    ScenarioConfig {
        url: env::var("SYNC_LAB_TEST_DATABASE_URL")
            .ok()
            .filter(|value| !value.is_empty())
            .unwrap_or_else(|| DEFAULT_URL.to_string()),
        kind,
        seed: 7,
        updates: 8,
        interval_ms: 15,
        poll_interval_ms: 10,
        slow_delay_ms: 35,
        queue_capacity: 2,
        timeout_ms: 8_000,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pg19_kyber_five_strategies_opt_in() {
    if env::var("SYNC_LAB_INTEGRATION").as_deref() != Ok("1") {
        return;
    }
    for kind in ScenarioKind::ALL {
        let report = run_scenario(config(kind))
            .await
            .unwrap_or_else(|error| panic!("{}: {error}", kind.as_str()));
        assert_eq!(report["trace_version"], "sync-lab-trace-v1");
        assert_eq!(report["scenario"], kind.as_str());
        assert_eq!(report["all_converged"], true, "{}", kind.as_str());
        assert_eq!(report["all_correct"], true, "{}", kind.as_str());
        let strategies = report["strategies"].as_array().unwrap();
        assert_eq!(strategies.len(), 5);
        assert_eq!(strategies[0]["strategy"], "polling");
        assert_eq!(strategies[1]["strategy"], "listen_notify");
        assert_eq!(strategies[2]["strategy"], "kyber_individual");
        assert_eq!(strategies[3]["strategy"], "kyber_shared");
        assert_eq!(strategies[4]["strategy"], "in_memory_reference");
        assert_eq!(strategies[2]["live_subscriptions"], 4);
        assert_eq!(strategies[3]["live_subscriptions"], 3);
        assert_eq!(strategies[4]["durable"], false);
        for strategy in strategies {
            assert_eq!(strategy["final_fresh_select_match"], true);
            assert_eq!(strategy["correctness"]["divergences"], 0);
            assert_eq!(strategy["viewers"].as_array().unwrap().len(), 4);
            assert_eq!(strategy["delivered"], 8);
        }
        if kind == ScenarioKind::SlowReader {
            let slow_viewer = &strategies[0]["viewers"][1];
            assert_eq!(slow_viewer["viewer"], 2);
            assert_eq!(slow_viewer["queue_max"], 2);
            assert!(slow_viewer["coalesced"].as_u64().unwrap() > 0);
            assert!(strategy_mailbox_dropped(&strategies[0]) > 0);
        }
        if kind == ScenarioKind::Recovery {
            for strategy in strategies {
                assert!(
                    strategy["reconnects"].as_u64().unwrap() >= 1,
                    "{} did not record reconnect",
                    strategy["strategy"]
                );
            }
        }
    }
}

fn strategy_mailbox_dropped(strategy: &serde_json::Value) -> u64 {
    strategy["mailbox_dropped"].as_u64().unwrap_or(0)
}
