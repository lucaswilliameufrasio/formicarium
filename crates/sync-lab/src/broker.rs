use std::collections::{BTreeMap, HashSet};
use std::sync::{Arc, Mutex};

use crate::mailbox::BoundedMailbox;
use crate::state::{ObservedState, VIEWERS, columns_for};
use crate::trace::{QueryKind, TraceStep, group_for_id, initial_value};

#[derive(Clone, Debug)]
struct MemRow {
    id: i64,
    group: &'static str,
    value: i64,
    version: i64,
}

struct Inner {
    rows: BTreeMap<i64, MemRow>,
    active: HashSet<usize>,
}

/// In-memory reference delivery broker. It is explicitly non-durable: state
/// lives only in this process and is never read back from PostgreSQL.
pub struct MemoryBroker {
    kind: QueryKind,
    inner: Mutex<Inner>,
    mailboxes: BTreeMap<usize, Arc<BoundedMailbox<ObservedState>>>,
}

impl MemoryBroker {
    pub fn new(
        kind: QueryKind,
        mailboxes: BTreeMap<usize, Arc<BoundedMailbox<ObservedState>>>,
    ) -> Arc<Self> {
        let mut rows = BTreeMap::new();
        for id in 1..=24 {
            rows.insert(
                id,
                MemRow {
                    id,
                    group: group_for_id(id),
                    value: initial_value(id),
                    version: 0,
                },
            );
        }
        let active = VIEWERS.iter().map(|viewer| viewer.id).collect();
        let broker = Arc::new(Self {
            kind,
            inner: Mutex::new(Inner { rows, active }),
            mailboxes,
        });
        for viewer in VIEWERS {
            broker.push_snapshot_for(viewer.id, viewer.group);
        }
        broker
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn snapshot_for(&self, group: &str) -> ObservedState {
        let inner = self.lock();
        let rows: Vec<&MemRow> = inner
            .rows
            .values()
            .filter(|row| row.group == group)
            .collect();
        match self.kind {
            QueryKind::Simple => {
                let mut out = Vec::with_capacity(rows.len());
                for row in rows {
                    out.push(vec![
                        Some(row.id.to_string()),
                        Some(row.group.to_string()),
                        Some(row.value.to_string()),
                        Some(row.version.to_string()),
                    ]);
                }
                ObservedState::new(columns_for(self.kind), out)
            }
            QueryKind::Complex => {
                let label = match group {
                    "alpha" => "A",
                    "beta" => "B",
                    _ => "C",
                };
                let count = rows.len() as i64;
                let total: i64 = rows.iter().map(|row| row.value).sum();
                let version = rows.iter().map(|row| row.version).max().unwrap_or(0);
                let out = vec![vec![
                    Some(group.to_string()),
                    Some(label.to_string()),
                    Some(count.to_string()),
                    Some(total.to_string()),
                    Some(version.to_string()),
                ]];
                ObservedState::new(columns_for(self.kind), out)
            }
        }
    }

    fn push_snapshot_for(&self, viewer_id: usize, group: &str) {
        if let Some(mailbox) = self.mailboxes.get(&viewer_id) {
            mailbox.push(self.snapshot_for(group));
        }
    }

    pub fn apply_step(&self, step: &TraceStep) {
        {
            let mut inner = self.lock();
            let group = group_for_id(step.id);
            inner.rows.insert(
                step.id,
                MemRow {
                    id: step.id,
                    group,
                    value: step.value,
                    version: step.seq,
                },
            );
        }
        for viewer in VIEWERS {
            if viewer.group == step.group {
                let active = self.lock().active.contains(&viewer.id);
                if active {
                    self.push_snapshot_for(viewer.id, viewer.group);
                }
            }
        }
    }

    pub fn disconnect(&self, viewer_id: usize) -> bool {
        self.lock().active.remove(&viewer_id)
    }

    pub fn reconnect(&self, viewer_id: usize) -> bool {
        let inserted = self.lock().active.insert(viewer_id);
        if let Some(viewer) = VIEWERS.iter().find(|viewer| viewer.id == viewer_id) {
            self.push_snapshot_for(viewer.id, viewer.group);
        }
        inserted
    }

    #[cfg(test)]
    pub fn active_count(&self) -> usize {
        self.lock().active.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::trace::{ScenarioKind, generate_trace};

    #[tokio::test]
    async fn broker_projects_simple_and_complex_authorized_states() {
        let mailboxes: BTreeMap<usize, Arc<BoundedMailbox<ObservedState>>> = VIEWERS
            .iter()
            .map(|viewer| (viewer.id, Arc::new(BoundedMailbox::new(8))))
            .collect();
        let broker = MemoryBroker::new(QueryKind::Simple, mailboxes.clone());
        assert_eq!(broker.snapshot_for("alpha").rows.len(), 8);
        assert_eq!(broker.snapshot_for("beta").rows.len(), 8);
        assert_eq!(broker.snapshot_for("gamma").rows.len(), 8);

        let trace = generate_trace(ScenarioKind::Hotspot, 3, 8, 1);
        let step = trace
            .steps
            .iter()
            .find(|step| step.group == "alpha")
            .unwrap()
            .clone();
        broker.apply_step(&step);
        let alpha = broker.snapshot_for("alpha");
        assert!(alpha.is_authorized_for("alpha"));
        assert!(
            alpha
                .rows
                .iter()
                .any(|row| row[3] == Some(step.seq.to_string()))
        );

        assert!(broker.disconnect(1));
        assert_eq!(broker.active_count(), 3);
        assert!(broker.reconnect(1));
        assert_eq!(broker.active_count(), 4);
    }

    #[test]
    fn complex_projection_aggregates_and_coalesces() {
        let mailboxes: BTreeMap<usize, Arc<BoundedMailbox<ObservedState>>> = VIEWERS
            .iter()
            .map(|viewer| (viewer.id, Arc::new(BoundedMailbox::new(8))))
            .collect();
        let broker = MemoryBroker::new(QueryKind::Complex, mailboxes);
        let trace = generate_trace(ScenarioKind::Complex, 5, 8, 1);
        for step in &trace.steps {
            broker.apply_step(step);
        }
        let alpha = broker.snapshot_for("alpha");
        assert_eq!(alpha.columns, columns_for(QueryKind::Complex));
        assert_eq!(alpha.rows.len(), 1);
        assert_eq!(alpha.rows[0][0].as_deref(), Some("alpha"));
        assert_eq!(alpha.rows[0][1].as_deref(), Some("A"));
        assert_eq!(alpha.rows[0][2].as_deref(), Some("8"));
        assert!(alpha.is_authorized_for("alpha"));
        let expected_version = trace
            .steps
            .iter()
            .filter(|step| step.group == "alpha")
            .map(|step| step.seq)
            .max();
        assert_eq!(alpha.max_version(), expected_version);
    }
}
