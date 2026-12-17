use std::fmt::Write as _;

pub const TRACE_VERSION: &str = "sync-lab-trace-v1";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QueryKind {
    Simple,
    Complex,
}

impl QueryKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Simple => "simple_authorized_view",
            Self::Complex => "complex_join_aggregate",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ScenarioKind {
    Sparse,
    Hotspot,
    Complex,
    SlowReader,
    Recovery,
}

impl ScenarioKind {
    pub const ALL: [Self; 5] = [
        Self::Sparse,
        Self::Hotspot,
        Self::Complex,
        Self::SlowReader,
        Self::Recovery,
    ];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Sparse => "sparse",
            Self::Hotspot => "hotspot",
            Self::Complex => "complex",
            Self::SlowReader => "slow_reader",
            Self::Recovery => "recovery",
        }
    }

    pub fn parse(value: &str) -> Result<Self, String> {
        match value.trim().to_ascii_lowercase().replace('-', "_").as_str() {
            "sparse" => Ok(Self::Sparse),
            "hotspot" => Ok(Self::Hotspot),
            "complex" => Ok(Self::Complex),
            "slow_reader" | "slowreader" => Ok(Self::SlowReader),
            "recovery" | "reconnect" => Ok(Self::Recovery),
            other => Err(format!(
                "--scenario must be one of sparse, hotspot, complex, slow_reader, recovery; got {other:?}"
            )),
        }
    }

    pub fn query_kind(self) -> QueryKind {
        match self {
            Self::Complex => QueryKind::Complex,
            _ => QueryKind::Simple,
        }
    }

    pub fn has_slow_reader(self) -> bool {
        matches!(self, Self::SlowReader)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TraceStep {
    pub seq: i64,
    pub id: i64,
    pub group: String,
    pub value: i64,
    pub delay_ms: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Trace {
    pub version: String,
    pub kind: ScenarioKind,
    pub seed: u64,
    pub fingerprint: String,
    pub steps: Vec<TraceStep>,
    pub recovery_at: Option<i64>,
    pub reconnect_at: Option<i64>,
}

pub fn group_for_id(id: i64) -> &'static str {
    match id {
        1..=8 => "alpha",
        9..=16 => "beta",
        17..=24 => "gamma",
        _ => "gamma",
    }
}

pub fn initial_value(id: i64) -> i64 {
    id * 10
}

#[derive(Clone, Debug)]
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

pub fn generate_trace(kind: ScenarioKind, seed: u64, updates: u64, interval_ms: u64) -> Trace {
    let updates = updates.max(1);
    let mut rng = SplitMix64::new(
        seed ^ (kind as u64).wrapping_mul(0x517c_c1b7_2722_0a95) ^ updates.wrapping_mul(17),
    );
    let mut steps = Vec::with_capacity(updates as usize);
    let recovery_at = if kind == ScenarioKind::Recovery {
        Some((updates / 2).max(1) as i64)
    } else {
        None
    };
    let reconnect_at = recovery_at.map(|at| {
        let next = at + 3;
        if next <= updates as i64 {
            next
        } else {
            updates as i64
        }
    });

    for index in 0..updates {
        let seq = index as i64 + 1;
        let id = match kind {
            ScenarioKind::Sparse => {
                let offset = (seed % 24) as i64;
                ((index as i64 + offset) % 24) + 1
            }
            ScenarioKind::Hotspot => {
                if index % 5 == 0 {
                    9 + (rng.next() % 2) as i64
                } else {
                    1 + (rng.next() % 3) as i64
                }
            }
            ScenarioKind::Complex => {
                if index % 2 == 0 {
                    1 + (rng.next() % 8) as i64
                } else if index % 5 == 0 {
                    17 + (rng.next() % 8) as i64
                } else {
                    9 + (rng.next() % 8) as i64
                }
            }
            ScenarioKind::SlowReader => {
                if index % 6 == 0 {
                    9 + (rng.next() % 8) as i64
                } else {
                    1 + (rng.next() % 3) as i64
                }
            }
            ScenarioKind::Recovery => {
                if index % 3 == 0 {
                    9 + (rng.next() % 4) as i64
                } else {
                    1 + (rng.next() % 8) as i64
                }
            }
        };
        let jitter = 80 + (rng.next() % 41);
        let delay_ms = if index == 0 {
            0
        } else {
            (interval_ms.saturating_mul(jitter) / 100).max(1)
        };
        let value = initial_value(id) + seq * 7 + (seed as i64 % 5);
        steps.push(TraceStep {
            seq,
            id,
            group: group_for_id(id).to_string(),
            value,
            delay_ms,
        });
    }

    let fingerprint = trace_fingerprint(kind, seed, &steps, recovery_at, reconnect_at);
    Trace {
        version: TRACE_VERSION.to_string(),
        kind,
        seed,
        fingerprint,
        steps,
        recovery_at,
        reconnect_at,
    }
}

fn fnv1a(bytes: &[u8], hash: &mut u64) {
    for byte in bytes {
        *hash ^= u64::from(*byte);
        *hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
}

fn trace_fingerprint(
    kind: ScenarioKind,
    seed: u64,
    steps: &[TraceStep],
    recovery_at: Option<i64>,
    reconnect_at: Option<i64>,
) -> String {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    fnv1a(TRACE_VERSION.as_bytes(), &mut hash);
    fnv1a(kind.as_str().as_bytes(), &mut hash);
    fnv1a(&seed.to_le_bytes(), &mut hash);
    fnv1a(&recovery_at.unwrap_or(-1).to_le_bytes(), &mut hash);
    fnv1a(&reconnect_at.unwrap_or(-1).to_le_bytes(), &mut hash);
    for step in steps {
        fnv1a(&step.seq.to_le_bytes(), &mut hash);
        fnv1a(&step.id.to_le_bytes(), &mut hash);
        fnv1a(step.group.as_bytes(), &mut hash);
        fnv1a(&step.value.to_le_bytes(), &mut hash);
        fnv1a(&step.delay_ms.to_le_bytes(), &mut hash);
    }
    let mut out = String::new();
    let _ = write!(out, "{hash:016x}");
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn trace_is_reproducible_and_versioned() {
        let a = generate_trace(ScenarioKind::Sparse, 7, 24, 10);
        let b = generate_trace(ScenarioKind::Sparse, 7, 24, 10);
        let c = generate_trace(ScenarioKind::Sparse, 8, 24, 10);
        assert_eq!(a, b);
        assert_eq!(a.fingerprint, b.fingerprint);
        assert_eq!(a.version, TRACE_VERSION);
        assert_ne!(a.fingerprint, c.fingerprint);
        assert_eq!(a.steps.len(), 24);
        assert_eq!(a.steps[0].delay_ms, 0);
        assert!(a.steps[1..].iter().all(|step| step.delay_ms >= 8));
    }

    #[test]
    fn scenarios_shape_the_seeded_trace() {
        let sparse = generate_trace(ScenarioKind::Sparse, 1, 24, 10);
        assert!(sparse.steps.iter().any(|s| s.group == "alpha"));
        assert!(sparse.steps.iter().any(|s| s.group == "beta"));
        assert!(sparse.steps.iter().any(|s| s.group == "gamma"));

        let hotspot = generate_trace(ScenarioKind::Hotspot, 1, 25, 10);
        let alpha = hotspot.steps.iter().filter(|s| s.group == "alpha").count();
        assert!(alpha >= 20, "hotspot should concentrate on alpha: {alpha}");

        let complex = generate_trace(ScenarioKind::Complex, 1, 20, 10);
        assert_eq!(complex.kind.query_kind(), QueryKind::Complex);
        assert!(complex.steps.iter().any(|s| s.group == "beta"));
        assert!(complex.steps.iter().any(|s| s.group == "gamma"));

        let slow = generate_trace(ScenarioKind::SlowReader, 1, 20, 10);
        assert_eq!(slow.kind, ScenarioKind::SlowReader);
        assert!(slow.steps.iter().filter(|s| s.group == "alpha").count() >= 14);

        let recovery = generate_trace(ScenarioKind::Recovery, 1, 10, 10);
        assert_eq!(recovery.recovery_at, Some(5));
        assert_eq!(recovery.reconnect_at, Some(8));
        assert!(
            recovery
                .steps
                .iter()
                .any(|s| s.seq > 5 && s.group == "alpha")
        );
    }

    #[test]
    fn scenario_names_parse() {
        assert_eq!(
            ScenarioKind::parse("slow-reader"),
            Ok(ScenarioKind::SlowReader)
        );
        assert_eq!(ScenarioKind::parse("RECOVERY"), Ok(ScenarioKind::Recovery));
        assert!(ScenarioKind::parse("unknown").is_err());
    }
}
