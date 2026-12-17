use std::time::Duration;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScenarioSize {
    Xs,
    S,
    M,
    L,
    Xl,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ScenarioSpec {
    pub agents: u64,
    pub connected_players: u64,
    pub tiles: u64,
    pub warmup: u64,
    pub updates: u64,
    pub interval_ms: u64,
    pub poll_interval_ms: u64,
    pub timeout_ms: u64,
    pub max_duration_ms: u64,
    pub max_backlog: u64,
    pub heavy: bool,
}

impl ScenarioSize {
    pub fn parse(value: &str) -> Result<Self, String> {
        match value.trim().to_ascii_uppercase().as_str() {
            "XS" => Ok(Self::Xs),
            "S" => Ok(Self::S),
            "M" => Ok(Self::M),
            "L" => Ok(Self::L),
            "XL" => Ok(Self::Xl),
            _ => Err(format!(
                "--scenario must be one of XS, S, M, L, XL; got {value:?}"
            )),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Xs => "XS",
            Self::S => "S",
            Self::M => "M",
            Self::L => "L",
            Self::Xl => "XL",
        }
    }

    fn tag(self) -> u64 {
        match self {
            Self::Xs => 1,
            Self::S => 2,
            Self::M => 3,
            Self::L => 4,
            Self::Xl => 5,
        }
    }

    pub fn spec(self) -> ScenarioSpec {
        match self {
            Self::Xs => ScenarioSpec {
                agents: 100,
                connected_players: 10,
                tiles: 1_000,
                warmup: 5,
                updates: 100,
                interval_ms: 20,
                poll_interval_ms: 10,
                timeout_ms: 2_000,
                max_duration_ms: 15_000,
                max_backlog: 50,
                heavy: false,
            },
            Self::S => ScenarioSpec {
                agents: 1_000,
                connected_players: 100,
                tiles: 10_000,
                warmup: 10,
                updates: 1_000,
                interval_ms: 10,
                poll_interval_ms: 10,
                timeout_ms: 2_000,
                max_duration_ms: 45_000,
                max_backlog: 200,
                heavy: false,
            },
            Self::M => ScenarioSpec {
                agents: 10_000,
                connected_players: 1_000,
                tiles: 100_000,
                warmup: 20,
                updates: 10_000,
                interval_ms: 5,
                poll_interval_ms: 10,
                timeout_ms: 3_000,
                max_duration_ms: 60_000,
                max_backlog: 500,
                heavy: false,
            },
            Self::L => ScenarioSpec {
                agents: 100_000,
                connected_players: 10_000,
                tiles: 1_000_000,
                warmup: 50,
                updates: 100_000,
                interval_ms: 2,
                poll_interval_ms: 10,
                timeout_ms: 3_000,
                max_duration_ms: 120_000,
                max_backlog: 2_000,
                heavy: true,
            },
            Self::Xl => ScenarioSpec {
                agents: 1_000_000,
                connected_players: 50_000,
                tiles: 10_000_000,
                warmup: 100,
                updates: 1_000_000,
                interval_ms: 1,
                poll_interval_ms: 10,
                timeout_ms: 5_000,
                max_duration_ms: 300_000,
                max_backlog: 5_000,
                heavy: true,
            },
        }
    }
}

struct SplitMix64 {
    state: u64,
}

impl SplitMix64 {
    fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    fn next(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
}

/// Deterministic per-update delay source for a scenario/seed/phase.
/// Legacy runs (no scenario) keep the exact fixed interval.
pub struct SeededSchedule {
    rng: SplitMix64,
    base_ns: u64,
}

impl SeededSchedule {
    pub fn new(size: ScenarioSize, seed: u64, phase: u64) -> Self {
        let mixed = seed
            ^ size.tag().wrapping_mul(0x9e37_79b9_7f4a_7c15)
            ^ phase.wrapping_mul(0xbf58_476d_1ce4_e5b9);
        Self {
            rng: SplitMix64::new(mixed),
            base_ns: size.spec().interval_ms.saturating_mul(1_000_000),
        }
    }

    pub fn next_delay(&mut self) -> Duration {
        let percent = 80 + (self.rng.next() % 41);
        let jittered = self.base_ns.saturating_mul(percent) / 100;
        Duration::from_nanos(jittered.max(100_000))
    }
}

pub fn trace_fingerprint(size: ScenarioSize, seed: u64) -> String {
    let spec = size.spec();
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    let mut feed = |bytes: &[u8]| {
        for byte in bytes {
            hash ^= u64::from(*byte);
            hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
        }
    };
    feed(size.as_str().as_bytes());
    for value in [
        seed,
        spec.agents,
        spec.connected_players,
        spec.tiles,
        spec.warmup,
        spec.updates,
        spec.interval_ms,
        spec.poll_interval_ms,
        spec.timeout_ms,
        spec.max_duration_ms,
        spec.max_backlog,
    ] {
        feed(&value.to_le_bytes());
    }
    format!("{hash:016x}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scenarios_have_documented_monotonic_sizes() {
        let sizes = [
            ScenarioSize::Xs,
            ScenarioSize::S,
            ScenarioSize::M,
            ScenarioSize::L,
            ScenarioSize::Xl,
        ];
        for pair in sizes.windows(2) {
            let left = pair[0].spec();
            let right = pair[1].spec();
            assert!(left.agents < right.agents);
            assert!(left.updates < right.updates);
        }
        assert!(!ScenarioSize::M.spec().heavy);
        assert!(ScenarioSize::L.spec().heavy);
        assert!(ScenarioSize::Xl.spec().heavy);
    }

    #[test]
    fn seeded_schedule_is_reproducible() {
        let mut left = SeededSchedule::new(ScenarioSize::Xs, 42, 2);
        let mut right = SeededSchedule::new(ScenarioSize::Xs, 42, 2);
        let mut other = SeededSchedule::new(ScenarioSize::Xs, 43, 2);
        let left_delays: Vec<_> = (0..8).map(|_| left.next_delay()).collect();
        let right_delays: Vec<_> = (0..8).map(|_| right.next_delay()).collect();
        let other_delays: Vec<_> = (0..8).map(|_| other.next_delay()).collect();
        assert_eq!(left_delays, right_delays);
        assert_ne!(left_delays, other_delays);
        assert_eq!(
            trace_fingerprint(ScenarioSize::Xs, 42),
            trace_fingerprint(ScenarioSize::Xs, 42)
        );
        assert_ne!(
            trace_fingerprint(ScenarioSize::Xs, 42),
            trace_fingerprint(ScenarioSize::Xs, 43)
        );
    }
}
