use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Instant;

use crate::state::{ObservedState, VIEWERS};

#[derive(Clone, Debug)]
struct ViewerData {
    id: usize,
    group: &'static str,
    seen_max_version: i64,
    last_state: Option<ObservedState>,
    authorized: bool,
    monotonic: bool,
    divergences: u64,
    observed_updates: u64,
    coalesced: u64,
    pending: u64,
    backlog_max: u64,
    snapshots: u64,
    latencies_ns: Vec<u64>,
}

struct Inner {
    write_time: BTreeMap<i64, Instant>,
    write_group: BTreeMap<i64, String>,
    viewers: Vec<ViewerData>,
    observed_global: BTreeSet<i64>,
}

pub struct MetricsCollector {
    inner: Mutex<Inner>,
    errors: AtomicU64,
    reconnects: AtomicU64,
}

#[derive(Clone, Debug)]
pub struct LatencySummary {
    pub samples: u64,
    pub p50_ms: Option<f64>,
    pub p95_ms: Option<f64>,
    pub p99_ms: Option<f64>,
}

#[derive(Clone, Debug)]
pub struct ViewerSummary {
    pub viewer: usize,
    pub group: &'static str,
    pub final_match: bool,
    pub authorized: bool,
    pub monotonic: bool,
    pub divergences: u64,
    pub observed_updates: u64,
    pub coalesced: u64,
    pub backlog_max: u64,
    pub snapshots: u64,
    pub latency: LatencySummary,
}

#[derive(Clone, Debug)]
pub struct CollectorSummary {
    pub offered: u64,
    pub delivered: u64,
    pub observed: u64,
    pub coalesced: u64,
    pub backlog_max: u64,
    pub errors: u64,
    pub reconnects: u64,
    pub divergences: u64,
    pub authorized: bool,
    pub monotonic: bool,
    pub final_match: bool,
    pub latency: LatencySummary,
    pub viewers: Vec<ViewerSummary>,
    pub observed_effects: u64,
}

impl MetricsCollector {
    pub fn new() -> Self {
        let viewers = VIEWERS
            .iter()
            .map(|viewer| ViewerData {
                id: viewer.id,
                group: viewer.group,
                seen_max_version: 0,
                last_state: None,
                authorized: true,
                monotonic: true,
                divergences: 0,
                observed_updates: 0,
                coalesced: 0,
                pending: 0,
                backlog_max: 0,
                snapshots: 0,
                latencies_ns: Vec::new(),
            })
            .collect();
        Self {
            inner: Mutex::new(Inner {
                write_time: BTreeMap::new(),
                write_group: BTreeMap::new(),
                viewers,
                observed_global: BTreeSet::new(),
            }),
            errors: AtomicU64::new(0),
            reconnects: AtomicU64::new(0),
        }
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn inc_error(&self) {
        self.errors.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_reconnect(&self) {
        self.reconnects.fetch_add(1, Ordering::Relaxed);
    }

    pub fn record_write(&self, seq: i64, group: &str, at: Instant) {
        let mut inner = self.lock();
        inner.write_time.insert(seq, at);
        inner.write_group.insert(seq, group.to_string());
        for viewer in &mut inner.viewers {
            if viewer.group == group {
                viewer.pending = viewer.pending.saturating_add(1);
                viewer.backlog_max = viewer.backlog_max.max(viewer.pending);
            }
        }
    }

    pub fn record_observation(&self, viewer_id: usize, state: ObservedState, at: Instant) {
        let mut guard = self.lock();
        let Inner {
            write_time,
            write_group,
            viewers,
            observed_global,
        } = &mut *guard;
        let Some(viewer) = viewers.iter_mut().find(|v| v.id == viewer_id) else {
            return;
        };
        let authorized = state.is_authorized_for(viewer.group);
        if !authorized {
            viewer.authorized = false;
            viewer.divergences = viewer.divergences.saturating_add(1);
        }
        let max_version = state.max_version().unwrap_or(0);
        if max_version < viewer.seen_max_version {
            viewer.monotonic = false;
            viewer.divergences = viewer.divergences.saturating_add(1);
        } else if max_version > viewer.seen_max_version {
            let group = viewer.group.to_string();
            let previous = viewer.seen_max_version;
            let steps: Vec<i64> = write_group
                .iter()
                .filter(|(seq, write_group)| {
                    **seq > previous && **seq <= max_version && write_group.as_str() == group
                })
                .map(|(seq, _)| *seq)
                .collect();
            for seq in &steps {
                if let Some(write_at) = write_time.get(seq) {
                    let latency = at
                        .saturating_duration_since(*write_at)
                        .as_nanos()
                        .min(u128::from(u64::MAX)) as u64;
                    viewer.latencies_ns.push(latency);
                }
                observed_global.insert(*seq);
            }
            if steps.len() > 1 {
                viewer.coalesced = viewer.coalesced.saturating_add(steps.len() as u64 - 1);
            }
            viewer.observed_updates = viewer.observed_updates.saturating_add(steps.len() as u64);
            let remaining = write_group
                .iter()
                .filter(|(seq, write_group)| **seq > max_version && write_group.as_str() == group)
                .count() as u64;
            viewer.pending = remaining;
            viewer.seen_max_version = max_version;
        }
        viewer.snapshots = viewer.snapshots.saturating_add(1);
        viewer.last_state = Some(state);
    }

    pub fn all_initialized(&self) -> bool {
        self.lock()
            .viewers
            .iter()
            .all(|viewer| viewer.last_state.is_some())
    }

    pub fn last_canonical(&self, viewer_id: usize) -> Option<String> {
        let inner = self.lock();
        inner
            .viewers
            .iter()
            .find(|viewer| viewer.id == viewer_id)
            .and_then(|viewer| viewer.last_state.as_ref())
            .map(ObservedState::canonical_text)
    }

    pub fn all_final_equal(&self, expected: &BTreeMap<usize, ObservedState>) -> bool {
        let inner = self.lock();
        inner.viewers.iter().all(|viewer| {
            expected
                .get(&viewer.id)
                .is_some_and(|expected_state| viewer.last_state.as_ref() == Some(expected_state))
        })
    }

    pub fn summarize(
        &self,
        offered: u64,
        delivered: u64,
        expected: &BTreeMap<usize, ObservedState>,
    ) -> CollectorSummary {
        let inner = self.lock();
        let mut all_latencies = Vec::new();
        let mut viewers = Vec::with_capacity(inner.viewers.len());
        let mut coalesced = 0u64;
        let mut backlog_max = 0u64;
        let mut divergences = 0u64;
        let mut authorized = true;
        let mut monotonic = true;
        let mut final_match = true;
        for viewer in &inner.viewers {
            all_latencies.extend_from_slice(&viewer.latencies_ns);
            let viewer_final = expected
                .get(&viewer.id)
                .is_some_and(|expected_state| viewer.last_state.as_ref() == Some(expected_state));
            if !viewer.authorized {
                authorized = false;
            }
            if !viewer.monotonic {
                monotonic = false;
            }
            if !viewer_final {
                final_match = false;
            }
            coalesced = coalesced.saturating_add(viewer.coalesced);
            backlog_max = backlog_max.max(viewer.backlog_max);
            divergences = divergences.saturating_add(viewer.divergences);
            viewers.push(ViewerSummary {
                viewer: viewer.id,
                group: viewer.group,
                final_match: viewer_final,
                authorized: viewer.authorized,
                monotonic: viewer.monotonic,
                divergences: viewer.divergences,
                observed_updates: viewer.observed_updates,
                coalesced: viewer.coalesced,
                backlog_max: viewer.backlog_max,
                snapshots: viewer.snapshots,
                latency: latency_summary(&viewer.latencies_ns),
            });
        }
        let observed = inner.observed_global.len() as u64;
        let observed_effects = inner
            .viewers
            .iter()
            .map(|viewer| viewer.observed_updates)
            .sum();
        CollectorSummary {
            offered,
            delivered,
            observed,
            coalesced,
            backlog_max,
            errors: self.errors.load(Ordering::Relaxed),
            reconnects: self.reconnects.load(Ordering::Relaxed),
            divergences,
            authorized,
            monotonic,
            final_match,
            latency: latency_summary(&all_latencies),
            viewers,
            observed_effects,
        }
    }
}

pub fn latency_summary(samples: &[u64]) -> LatencySummary {
    let mut sorted = samples.to_vec();
    sorted.sort_unstable();
    LatencySummary {
        samples: sorted.len() as u64,
        p50_ms: percentile_ms(&sorted, 0.50),
        p95_ms: percentile_ms(&sorted, 0.95),
        p99_ms: percentile_ms(&sorted, 0.99),
    }
}

fn percentile_ms(sorted: &[u64], quantile: f64) -> Option<f64> {
    if sorted.is_empty() {
        return None;
    }
    let rank = ((sorted.len() as f64) * quantile).ceil() as usize;
    let index = rank.saturating_sub(1).min(sorted.len() - 1);
    Some(sorted[index] as f64 / 1_000_000.0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    fn state(group: &str, version: i64) -> ObservedState {
        ObservedState::new(
            &["id", "group_key", "value", "version"],
            vec![vec![
                Some("1".into()),
                Some(group.into()),
                Some("10".into()),
                Some(version.to_string()),
            ]],
        )
    }

    #[test]
    fn percentile_uses_nearest_rank() {
        let summary = latency_summary(&[1_000_000, 2_000_000, 3_000_000, 4_000_000, 100_000_000]);
        assert_eq!(summary.samples, 5);
        assert_eq!(summary.p50_ms, Some(3.0));
        assert_eq!(summary.p95_ms, Some(100.0));
        assert_eq!(summary.p99_ms, Some(100.0));
        assert_eq!(latency_summary(&[]).p50_ms, None);
    }

    #[test]
    fn collector_tracks_latency_coalescing_and_backlog() {
        let collector = MetricsCollector::new();
        let base = Instant::now();
        collector.record_write(1, "alpha", base);
        collector.record_write(2, "alpha", base + Duration::from_millis(1));
        collector.record_write(3, "beta", base + Duration::from_millis(2));
        {
            let inner = collector.lock();
            let alpha = &inner.viewers[0];
            assert_eq!(alpha.pending, 2);
            assert_eq!(alpha.backlog_max, 2);
        }
        collector.record_observation(1, state("alpha", 2), base + Duration::from_millis(10));
        collector.record_observation(3, state("beta", 3), base + Duration::from_millis(12));
        let expected: BTreeMap<usize, ObservedState> = BTreeMap::from([
            (1, state("alpha", 2)),
            (2, state("alpha", 2)),
            (3, state("beta", 3)),
            (4, state("gamma", 0)),
        ]);
        // Viewer 2 has not observed its initial state yet, so final_match is false.
        let summary = collector.summarize(3, 3, &expected);
        assert!(!summary.final_match);
        assert_eq!(summary.viewers[0].coalesced, 1);
        assert_eq!(summary.viewers[0].observed_updates, 2);
        assert_eq!(summary.viewers[0].backlog_max, 2);
        assert_eq!(summary.observed, 3);
        assert!(summary.authorized);
        assert!(summary.monotonic);
    }

    #[test]
    fn unauthorized_and_regressing_states_count_as_divergence() {
        let collector = MetricsCollector::new();
        let base = Instant::now();
        collector.record_write(1, "alpha", base);
        collector.record_write(2, "alpha", base);
        collector.record_observation(1, state("alpha", 2), base + Duration::from_millis(1));
        collector.record_observation(1, state("beta", 2), base + Duration::from_millis(2));
        collector.record_observation(1, state("alpha", 1), base + Duration::from_millis(3));
        let expected = BTreeMap::new();
        let summary = collector.summarize(2, 2, &expected);
        assert!(!summary.authorized);
        assert!(!summary.monotonic);
        assert!(summary.divergences >= 2);
    }
}
