use super::*;
use tokio_postgres::{Client as Pg, NoTls};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn economy_replays_and_rejects_overdraft() {
        let mut a = SessionState::new(Default::default()).unwrap();
        let mut b = SessionState::new(Default::default()).unwrap();
        let events = vec![a.upgrade(1).unwrap(), a.upgrade(1).unwrap()];
        let before = a.view(1);
        assert!(a.upgrade(1).is_err());
        assert_eq!(before, a.view(1));
        replay(&mut b, events).unwrap();
        for _ in 0..10 {
            replay(&mut b, vec![a.step().unwrap()]).unwrap();
        }
        assert_eq!(a.economy.to_canonical(), b.economy.to_canonical());
        assert_eq!(b.view(1).level, 2);
        assert_eq!(b.view(2).level, 0);
        assert!(replay(&mut b, vec![Event::Tick { tick: 45 }]).is_err());
    }

    #[tokio::test]
    #[ignore = "requires isolated FORMICARIUM_TEST_DATABASE_URL"]
    async fn atomic_compare_and_swap() {
        let url = std::env::var("FORMICARIUM_TEST_DATABASE_URL").unwrap();
        let (db, _) = connect(&url).await.unwrap();
        let store = Store {
            db,
            room: format!("cas{}", std::process::id()),
        };
        let mut state = SessionState::new(Default::default()).unwrap();
        store
            .create(&state, r#"{"host":"","invitations":{},"sessions":{}}"#)
            .await
            .unwrap();
        let e = state.apply_claim(1, 0).unwrap();
        state.commit_event(e, &[1]);
        store.commit(&state, 0).await.unwrap();
        assert!(store.commit(&state, 0).await.is_err());
        state.pending.clear();
        let tick = state.step().unwrap();
        state.commit_event(tick, &[1, 2]);
        let upgrade = state.upgrade(2).unwrap();
        state.commit_event(upgrade, &[2]);
        store.commit(&state, 1).await.unwrap();
        assert_eq!(
            store.restore(Default::default()).await.unwrap().0.audit(),
            state.audit()
        );
        assert!(
            store
                .restore(SessionConfig {
                    seed: 1,
                    ..Default::default()
                })
                .await
                .is_err()
        );
    }
}

#[derive(Clone)]
pub(super) struct Store {
    pub db: Arc<Pg>,
    pub room: String,
}

fn error(e: tokio_postgres::Error) -> String {
    e.as_db_error()
        .map(|d| d.message().to_string())
        .unwrap_or_else(|| "database unavailable".into())
}

pub(super) async fn connect(url: &str) -> Result<(Arc<Pg>, u64), String> {
    let (db, connection) = tokio_postgres::connect(url, NoTls).await.map_err(error)?;
    tokio::spawn(async move {
        let _ = connection.await;
    });
    // After a crash, PostgreSQL may keep the previous backend (and its
    // advisory lock) alive until it notices the dead client. Wait a bounded
    // time instead of failing the restart; a live owner still blocks startup.
    let wait_ms: u64 = std::env::var("FORMICARIUM_LOCK_WAIT_MS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(15_000);
    let deadline = std::time::Instant::now() + std::time::Duration::from_millis(wait_ms);
    loop {
        let locked = db
            .query_one("SELECT pg_try_advisory_lock(6420019)", &[])
            .await
            .map_err(error)?
            .get::<_, bool>(0);
        if locked {
            break;
        }
        if std::time::Instant::now() >= deadline {
            return Err("another Atlas server owns this database".into());
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    db.batch_execute(include_str!("../migrations/001_rooms.sql"))
        .await
        .map_err(error)?;
    let runs:i64=db.query_one("INSERT INTO atlas_runs VALUES(true,1) ON CONFLICT(id) DO UPDATE SET starts=atlas_runs.starts+1 RETURNING starts",&[]).await.map_err(error)?.get(0);
    Ok((Arc::new(db), (runs - 1) as u64))
}

fn audit(state: &SessionState) -> String {
    let mut a = state.audit();
    a.slow_evictions = 0;
    serde_json::to_string(&a).unwrap()
}

// Reuse command validation on recovery. A gap, different deterministic result
// or incompatible generation algorithm must stop startup before any broadcast.
fn replay(state: &mut SessionState, events: Vec<Event>) -> Result<(), String> {
    for expected in events {
        let actual = match expected {
            Event::Claim { player, region, .. } => state.apply_claim(player, region),
            Event::ProposalCreated {
                from, to, amount, ..
            } => state.create_proposal(from, to, amount),
            Event::Transfer {
                to, proposal_id, ..
            } => state.accept_proposal(to, proposal_id).map(|v| v.0),
            Event::ProposalRejected {
                from, proposal_id, ..
            } => state.reject_proposal(from, proposal_id),
            Event::Upgrade { player, .. } if state.realms.contains_key(&player) => {
                state.upgrade(player)
            }
            Event::Upgrade { .. } => return Err("unknown realm".into()),
            Event::Tick { .. } => Ok(state.step()?),
        }
        .map_err(|e| e.0)?;
        if actual != expected {
            return Err("journal mismatch".into());
        }
        state.version += 1;
    }
    Ok(())
}

impl Store {
    pub async fn create(&self, state: &SessionState, access: &str) -> Result<(), String> {
        let config = serde_json::to_string(&state.config).unwrap();
        self.db
            .execute(
                "INSERT INTO atlas_rooms VALUES($1,$2,0,$3,$4)",
                &[&self.room, &config, &audit(state), &access],
            )
            .await
            .map_err(error)?;
        Ok(())
    }
    pub async fn access(&self, value: &str) -> Result<(), String> {
        if self
            .db
            .execute(
                "UPDATE atlas_rooms SET access_state=$2 WHERE session_id=$1",
                &[&self.room, &value],
            )
            .await
            .map_err(error)?
            != 1
        {
            return Err("missing room".into());
        }
        Ok(())
    }
    pub async fn restore(&self, config: SessionConfig) -> Result<(SessionState, String), String> {
        let row = self
            .db
            .query_one(
                "SELECT config,version,audit,access_state FROM atlas_rooms WHERE session_id=$1",
                &[&self.room],
            )
            .await
            .map_err(error)?;
        if row.get::<_, String>(0) != serde_json::to_string(&config).unwrap() {
            return Err(format!("configuration mismatch for {}", self.room));
        }
        let mut state = SessionState::new(config)?;
        let rows = self
            .db
            .query_raw(
                "SELECT version,batch FROM atlas_events WHERE session_id=$1 ORDER BY version",
                [&self.room],
            )
            .await
            .map_err(error)?;
        tokio::pin!(rows);
        while let Some(row) = rows.next().await {
            let row = row.map_err(error)?;
            replay(
                &mut state,
                serde_json::from_str(row.get(1)).map_err(|_| "invalid journal")?,
            )?;
            if row.get::<_, i64>(0) != state.version as i64 {
                return Err("journal gap".into());
            }
        }
        if row.get::<_, i64>(1) != state.version as i64 || row.get::<_, String>(2) != audit(&state)
        {
            return Err("room audit mismatch".into());
        }
        Ok((state, row.get(3)))
    }
    pub async fn commit(&self, state: &SessionState, previous: u64) -> Result<(), String> {
        let batch =
            serde_json::to_string(&state.pending.iter().map(|v| &v.0).collect::<Vec<_>>()).unwrap();
        let n = self
            .db
            .execute(
                "WITH changed AS (
            UPDATE atlas_rooms SET version=$2,audit=$3 WHERE session_id=$1 AND version=$4
            RETURNING session_id,version)
            INSERT INTO atlas_events SELECT session_id,version,$5 FROM changed",
                &[
                    &self.room,
                    &(state.version as i64),
                    &audit(state),
                    &(previous as i64),
                    &batch,
                ],
            )
            .await
            .map_err(error)?;
        if n != 1 {
            return Err("stale room version".into());
        }
        Ok(())
    }
}
