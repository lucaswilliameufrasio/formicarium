use super::*;
use std::sync::atomic::AtomicU8;
use tokio_postgres::{Client as Pg, NoTls};

#[cfg(test)]
mod tests {
    use super::*;

    /// PostgreSQL tests share one advisory lock per database; run them one at a time.
    static PG: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    fn url() -> String {
        std::env::var("FORMICARIUM_TEST_DATABASE_URL").unwrap()
    }

    async fn store(url: &str, room: &str, checkpoint_every: u64) -> Store {
        let (db, _) = connect(url, None).await.unwrap();
        Store {
            db,
            room: format!("{room}{}", std::process::id()),
            checkpoint_every,
            journal_retain: None,
            compacting: Default::default(),
        }
    }

    /// Commit one event the way the room actor does.
    async fn commit(store: &Store, state: &mut SessionState, event: Event) {
        state.commit_event(event, &[1, 2]);
        if let Some(version) = store.commit(state, state.version - 1).await.unwrap() {
            state.checkpoint_version = version;
        }
        state.pending.clear();
    }

    /// A claim, ticks, an upgrade and proposals, so every audited field moves.
    fn event(state: &mut SessionState, i: u64) -> Event {
        match i {
            0 => state.apply_claim(1, 0).unwrap(),
            _ if i.is_multiple_of(3) => state.step().unwrap(),
            _ => state
                .create_proposal(1 + (i % 2) as u32, 2 - (i % 2) as u32, 7)
                .unwrap(),
        }
        .clone()
    }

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

    #[test]
    fn schema_names_are_restricted() {
        assert!(valid_schema("gs_0a1b") && valid_schema("_x"));
        for bad in ["", "Upper", "1abc", "a-b", "a;drop", &"a".repeat(49)] {
            assert!(!valid_schema(bad), "{bad}");
        }
    }

    #[test]
    fn snapshot_round_trips_and_rejects_foreign_rooms() {
        let mut state = SessionState::new(Default::default()).unwrap();
        for i in 0..8 {
            let e = event(&mut state, i);
            state.commit_event(e, &[1]);
        }
        let text = snapshot(&state);
        let restored = from_snapshot(Default::default(), &text).unwrap();
        assert_eq!(audit(&restored), audit(&state));
        let other = SessionConfig {
            seed: 1,
            ..Default::default()
        };
        assert!(from_snapshot(other, &text).is_err());
        let negative = text.replacen("\"stockpiles\":{\"1\":", "\"stockpiles\":{\"1\":-", 1);
        assert!(from_snapshot(Default::default(), &negative).is_err());
        assert!(from_snapshot(Default::default(), "{\"format\":2}").is_err());
    }

    #[tokio::test]
    #[ignore = "requires isolated FORMICARIUM_TEST_DATABASE_URL"]
    async fn atomic_compare_and_swap() {
        let _guard = PG.lock().await;
        let store = store(&url(), "cas", 256).await;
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
            store
                .restore(Default::default())
                .await
                .unwrap()
                .state
                .audit(),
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

    #[tokio::test]
    #[ignore = "requires isolated FORMICARIUM_TEST_DATABASE_URL"]
    async fn checkpoints_survive_crash_corruption_and_loss() {
        let _guard = PG.lock().await;
        let store = store(&url(), "ckpt", 4).await;
        let mut live = SessionState::new(Default::default()).unwrap();
        store
            .create(&live, r#"{"host":"","invitations":{},"sessions":{}}"#)
            .await
            .unwrap();
        for i in 0..10 {
            let e = event(&mut live, i);
            commit(&store, &mut live, e).await;
        }
        assert_eq!(live.checkpoint_version, 8);
        let restore = || async { store.restore(Default::default()).await };

        // Crash between checkpoints: restore from version 8 plus two events.
        let r = restore().await.unwrap();
        assert_eq!(audit(&r.state), audit(&live));
        assert_eq!((r.state.checkpoint_version, r.rejected), (8, 0));
        assert!(!r.needs_checkpoint);
        let kept: Vec<i64> = store
            .db
            .query(
                "SELECT version FROM atlas_checkpoints WHERE session_id=$1 ORDER BY version",
                &[&store.room],
            )
            .await
            .unwrap()
            .iter()
            .map(|row| row.get(0))
            .collect();
        assert_eq!(kept, [4, 8], "older checkpoints are pruned");

        // Corrupted snapshot: fall back to version 4.
        let corrupt = |sql: &'static str| {
            let store = store.clone();
            async move { store.db.execute(sql, &[&store.room]).await.unwrap() }
        };
        corrupt(
            "UPDATE atlas_checkpoints SET state='{\"format\":1}' WHERE session_id=$1 AND version=8",
        )
        .await;
        let r = restore().await.unwrap();
        assert_eq!(audit(&r.state), audit(&live));
        assert_eq!((r.state.checkpoint_version, r.rejected), (4, 1));
        assert!(r.needs_checkpoint);

        // Snapshot that no longer matches its audit: fall back to genesis.
        corrupt("UPDATE atlas_checkpoints SET audit=replace(audit,'\"tick\":','\"tick\":9') WHERE session_id=$1 AND version=4").await;
        let r = restore().await.unwrap();
        assert_eq!(audit(&r.state), audit(&live));
        assert_eq!((r.state.checkpoint_version, r.rejected), (0, 2));

        // A fresh checkpoint at the head replaces the corrupted one.
        store.checkpoint(&r.state).await.unwrap();
        let r = restore().await.unwrap();
        assert_eq!((r.state.checkpoint_version, r.rejected), (10, 0));
        assert!(!r.needs_checkpoint);

        // Missing checkpoints: replay from genesis.
        corrupt("DELETE FROM atlas_checkpoints WHERE session_id=$1").await;
        let r = restore().await.unwrap();
        assert_eq!(audit(&r.state), audit(&live));
        assert!(r.needs_checkpoint);

        // Negative stockpiles cannot be checkpointed.
        assert!(
            store
                .db
                .execute(
                    "INSERT INTO atlas_checkpoints VALUES($1,99,NULL,'{\"stockpiles\":{\"1\":-1}}')",
                    &[&store.room],
                )
                .await
                .is_err()
        );

        // A journal gap after the base checkpoint stops startup.
        corrupt("DELETE FROM atlas_events WHERE session_id=$1 AND version=6").await;
        assert!(restore().await.is_err());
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

    #[tokio::test]
    #[ignore = "requires isolated FORMICARIUM_TEST_DATABASE_URL"]
    async fn compaction_prunes_only_a_verified_journal() {
        let _guard = PG.lock().await;
        let mut store = store(&url(), "compact", 4).await;
        let mut live = SessionState::new(Default::default()).unwrap();
        store
            .create(&live, r#"{"host":"","invitations":{},"sessions":{}}"#)
            .await
            .unwrap();
        for i in 0..10 {
            let e = event(&mut live, i);
            commit(&store, &mut live, e).await;
        }
        let config = SessionConfig::default();
        let (db, room) = (store.db.clone(), store.room.clone());
        let events = || async {
            db.query(
                "SELECT version FROM atlas_events WHERE session_id=$1 ORDER BY version",
                &[&room],
            )
            .await
            .unwrap()
            .iter()
            .map(|row| row.get::<_, i64>(0))
            .collect::<Vec<_>>()
        };
        let sql = |sql: &'static str| {
            let (db, room) = (db.clone(), room.clone());
            async move { db.execute(sql, &[&room]).await.unwrap() }
        };
        assert_eq!(store.compact(&config).await, Ok(Compaction::Skipped));

        // The newer checkpoint no longer matches what the journal replays to:
        // nothing is deleted.
        store.journal_retain = Some(2);
        sql("UPDATE atlas_checkpoints SET audit=replace(audit,'\"tick\":','\"tick\":9') WHERE session_id=$1 AND version=8").await;
        assert!(store.compact(&config).await.is_err());
        assert_eq!(events().await, (1..=10).collect::<Vec<_>>());
        sql("UPDATE atlas_checkpoints SET audit=replace(audit,'\"tick\":9','\"tick\":') WHERE session_id=$1 AND version=8").await;

        // A pruning statement that dies before committing (the backend is
        // terminated mid-transaction) leaves the journal as it was.
        let (victim, connection) = tokio_postgres::connect(&url(), NoTls).await.unwrap();
        tokio::spawn(connection);
        victim.batch_execute("BEGIN").await.unwrap();
        let pid: i32 = victim
            .query_one("SELECT pg_backend_pid()", &[])
            .await
            .unwrap()
            .get(0);
        let n: i64 = victim
            .query_one(PRUNE, &[&room, &8i64])
            .await
            .unwrap()
            .get(0);
        assert_eq!(n, 8);
        db.execute("SELECT pg_terminate_backend($1)", &[&pid])
            .await
            .unwrap();
        assert!(victim.batch_execute("COMMIT").await.is_err());
        assert_eq!(events().await, (1..=10).collect::<Vec<_>>());

        // Retention keeps two versions behind the older checkpoint (4).
        assert_eq!(store.compact(&config).await, Ok(Compaction::Pruned(2)));
        assert_eq!(store.compact(&config).await, Ok(Compaction::Skipped));
        store.journal_retain = Some(0);
        assert_eq!(store.compact(&config).await, Ok(Compaction::Pruned(2)));
        assert_eq!(events().await, (5..=10).collect::<Vec<_>>());

        let r = store.restore(config.clone()).await.unwrap();
        assert_eq!(audit(&r.state), audit(&live));
        assert_eq!((r.state.checkpoint_version, r.replayed), (8, 2));

        // The older checkpoint still restores the room on its own.
        sql(
            "UPDATE atlas_checkpoints SET state='{\"format\":1}' WHERE session_id=$1 AND version=8",
        )
        .await;
        let r = store.restore(config.clone()).await.unwrap();
        assert_eq!(audit(&r.state), audit(&live));
        assert_eq!((r.state.checkpoint_version, r.replayed), (4, 6));

        // With no valid checkpoint left the pruned journal cannot rebuild the
        // room from genesis, and startup stops instead of guessing.
        sql(
            "UPDATE atlas_checkpoints SET state='{\"format\":1}' WHERE session_id=$1 AND version=4",
        )
        .await;
        assert!(store.restore(config).await.is_err());
    }

    #[tokio::test]
    #[ignore = "requires isolated FORMICARIUM_TEST_DATABASE_URL"]
    async fn compaction_races_commits_on_another_connection() {
        let _guard = PG.lock().await;
        let store = store(&url(), "race", 4).await;
        let (other, connection) = tokio_postgres::connect(&url(), NoTls).await.unwrap();
        tokio::spawn(connection);
        let compactor = Store {
            db: Arc::new(other),
            journal_retain: Some(0),
            ..store.clone()
        };
        let mut live = SessionState::new(Default::default()).unwrap();
        store
            .create(&live, r#"{"host":"","invitations":{},"sessions":{}}"#)
            .await
            .unwrap();
        let config = SessionConfig::default();
        let mut pruned = 0;
        for i in 0..60 {
            let e = event(&mut live, i);
            let (_, result) =
                tokio::join!(commit(&store, &mut live, e), compactor.compact(&config));
            if let Compaction::Pruned(n) = result.unwrap() {
                pruned += n;
            }
        }
        let r = store.restore(config.clone()).await.unwrap();
        assert_eq!(audit(&r.state), audit(&live));
        assert_eq!(r.state.checkpoint_version, 60);
        let oldest: i64 = store
            .db
            .query_one(
                "SELECT min(version) FROM atlas_events WHERE session_id=$1",
                &[&store.room],
            )
            .await
            .unwrap()
            .get(0);
        // Every event up to the older checkpoint went, none after it.
        assert!(
            pruned >= 52 && oldest as u64 == pruned + 1,
            "{pruned} {oldest}"
        );
    }

    #[tokio::test]
    #[ignore = "requires isolated FORMICARIUM_TEST_DATABASE_URL"]
    async fn migrates_001_rooms_to_checkpoints() {
        let _guard = PG.lock().await;
        let schema = format!("mig{}", std::process::id());
        let (admin, connection) = tokio_postgres::connect(&url(), NoTls).await.unwrap();
        tokio::spawn(connection);
        admin
            .batch_execute(&format!(
                "DROP SCHEMA IF EXISTS {schema} CASCADE; CREATE SCHEMA {schema};
                 SET search_path TO {schema};
                 {}",
                include_str!("../migrations/001_rooms.sql")
            ))
            .await
            .unwrap();
        // Rooms written the way the 001 server did: events plus head audit.
        let config = serde_json::to_string(&SessionConfig::default()).unwrap();
        let legacy = |room: &str| {
            let mut state = SessionState::new(Default::default()).unwrap();
            let mut events = String::new();
            for i in 0..6 {
                let e = event(&mut state, i);
                state.version += 1;
                let batch = serde_json::to_string(&[e]).unwrap();
                events.push_str(&format!(
                    "INSERT INTO atlas_events VALUES('{room}',{},'{batch}');",
                    state.version
                ));
            }
            (events, audit(&state), state)
        };
        let (events, head, good) = legacy("good");
        admin
            .batch_execute(&format!(
                "INSERT INTO atlas_rooms VALUES('good','{config}',6,'{head}','{{}}');{events}"
            ))
            .await
            .unwrap();
        // A migration interrupted mid-transaction leaves the 001 schema.
        let (victim, connection) = tokio_postgres::connect(&url(), NoTls).await.unwrap();
        tokio::spawn(connection);
        victim
            .batch_execute(&format!(
                "BEGIN; SET LOCAL search_path TO {schema}; {}",
                include_str!("../migrations/002_checkpoints.sql")
            ))
            .await
            .unwrap();
        let pid: i32 = victim
            .query_one("SELECT pg_backend_pid()", &[])
            .await
            .unwrap()
            .get(0);
        admin
            .execute("SELECT pg_terminate_backend($1)", &[&pid])
            .await
            .unwrap();
        let checkpoints: Option<String> = admin
            .query_one("SELECT to_regclass('atlas_checkpoints')::text", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(checkpoints, None);

        let sep = if url().contains('?') { '&' } else { '?' };
        let scoped = format!("{}{sep}options=-c%20search_path%3D{schema}", url());
        let store = Store {
            db: connect(&scoped, None).await.unwrap().0,
            room: "good".into(),
            checkpoint_every: 256,
            journal_retain: Some(0),
            compacting: Default::default(),
        };
        let r = store.restore(Default::default()).await.unwrap();
        assert_eq!(audit(&r.state), audit(&good));
        assert!(r.needs_checkpoint, "legacy rooms get a full checkpoint");
        // Only one full checkpoint will exist: the journal stays whole.
        assert_eq!(
            store.compact(&Default::default()).await,
            Ok(Compaction::Skipped)
        );
        store.checkpoint(&r.state).await.unwrap();
        assert_eq!(
            store.compact(&Default::default()).await,
            Ok(Compaction::Skipped)
        );
        let r = store.restore(Default::default()).await.unwrap();
        assert_eq!((r.state.checkpoint_version, r.needs_checkpoint), (6, false));
        let applied: Vec<i32> = store
            .db
            .query("SELECT version FROM atlas_migrations ORDER BY version", &[])
            .await
            .unwrap()
            .iter()
            .map(|row| row.get(0))
            .collect();
        assert_eq!(applied, [1, 2]);

        // A migrated audit that replay does not reproduce stops startup.
        let (events, head, _) = legacy("bad");
        let head = head.replacen("\"tick\":", "\"tick\":9", 1);
        store
            .db
            .batch_execute(&format!(
                "INSERT INTO atlas_rooms VALUES('bad','{config}',6,'{{}}');{events}
                 INSERT INTO atlas_checkpoints VALUES('bad',6,NULL,'{head}');"
            ))
            .await
            .unwrap();
        let bad = Store {
            room: "bad".into(),
            ..store.clone()
        };
        assert!(bad.restore(Default::default()).await.is_err());
        drop((store, bad));
        admin
            .batch_execute(&format!("DROP SCHEMA {schema} CASCADE"))
            .await
            .unwrap();
    }

    fn command(action: &str, region: Option<u32>, to: Option<u32>) -> ClientMessage {
        ClientMessage::Command {
            id: Some(action.into()),
            action: action.into(),
            region,
            to,
            amount: to.map(|_| 5),
            proposal_id: None,
        }
    }

    async fn player(session: &SessionHandle, id: u32) -> mpsc::Receiver<ServerMessage> {
        let (tx, mut rx) = mpsc::channel(64);
        session
            .register(id as u64, ClientRole::Player(id), tx)
            .await
            .unwrap();
        assert!(matches!(
            rx.recv().await,
            Some(ServerMessage::Snapshot { .. })
        ));
        rx
    }

    async fn next(rx: &mut mpsc::Receiver<ServerMessage>) -> Option<ServerMessage> {
        tokio::time::timeout(Duration::from_secs(3), rx.recv())
            .await
            .expect("no message within 3 s")
    }

    /// A wait window makes the batch deterministic: all four commands are
    /// queued before it closes.
    fn windowed() -> Batching {
        Batching {
            max_events: 64,
            max_wait: Duration::from_millis(300),
        }
    }

    #[tokio::test]
    #[ignore = "requires isolated FORMICARIUM_TEST_DATABASE_URL"]
    async fn group_commit_keeps_order_and_releases_replies_after_commit() {
        let _guard = PG.lock().await;
        let store = store(&url(), "group", 256).await;
        let state = SessionState::new(Default::default()).unwrap();
        let metrics = state.metrics.clone();
        store
            .create(&state, r#"{"host":"","invitations":{},"sessions":{}}"#)
            .await
            .unwrap();
        let session = start(state, Some(store.clone()), windowed()).unwrap();
        let mut p1 = player(&session, 1).await;
        let mut p2 = player(&session, 2).await;
        for (client, message) in [
            (1, command("claim", Some(0), None)),
            (2, command("claim", Some(0), None)),
            (1, command("upgrade", None, None)),
            (2, command("propose_transfer", None, Some(1))),
        ] {
            session.send_command(client, message).await.unwrap();
        }
        // Player 2 sees the three accepted events in serial order, then the
        // conflict that was evaluated against the uncommitted claim.
        let mut versions = Vec::new();
        for _ in 0..3 {
            match next(&mut p2).await {
                Some(ServerMessage::Update { version, .. }) => versions.push(version),
                other => panic!("expected update, got {other:?}"),
            }
        }
        assert_eq!(versions, [1, 2, 3]);
        match next(&mut p2).await {
            Some(ServerMessage::Error {
                code, request_id, ..
            }) => {
                assert_eq!(
                    (code.as_str(), request_id.as_deref()),
                    ("conflict", Some("claim"))
                );
            }
            other => panic!("expected conflict, got {other:?}"),
        }
        // Each update carries player 1's economy after that event: the claim
        // still shows the wood the upgrade later in the same batch spends.
        let initial = SessionState::new(Default::default()).unwrap().view(1);
        for expected_level in [0, 1] {
            match next(&mut p1).await {
                Some(ServerMessage::Update {
                    private: Some(view),
                    ..
                }) => {
                    assert_eq!(view.economy.level, expected_level);
                    assert_eq!(view.economy.wood, initial.wood - 10 * expected_level as i64);
                }
                other => panic!("expected private update, got {other:?}"),
            }
        }
        assert_eq!(metrics.get("commits_total"), 1);
        assert_eq!(metrics.get("committed_events_total"), 3);
        assert_eq!(metrics.get("accepted_total"), 3);
        let live = session.audit().await.unwrap();
        let restored = store.restore(Default::default()).await.unwrap().state;
        assert_eq!(restored.audit(), live);
    }

    #[tokio::test]
    #[ignore = "requires isolated FORMICARIUM_TEST_DATABASE_URL"]
    async fn failed_batch_is_never_acknowledged_or_broadcast() {
        let _guard = PG.lock().await;
        let store = store(&url(), "fail", 256).await;
        let state = SessionState::new(Default::default()).unwrap();
        store
            .create(&state, r#"{"host":"","invitations":{},"sessions":{}}"#)
            .await
            .unwrap();
        let session = start(state, Some(store.clone()), windowed()).unwrap();
        let mut p1 = player(&session, 1).await;
        let mut p2 = player(&session, 2).await;
        // Another writer moves the room version, so the batch commit fails.
        store
            .db
            .execute(
                "UPDATE atlas_rooms SET version=version+100 WHERE session_id=$1",
                &[&store.room],
            )
            .await
            .unwrap();
        session
            .send_command(1, command("claim", Some(0), None))
            .await
            .unwrap();
        session
            .send_command(2, command("claim", Some(0), None))
            .await
            .unwrap();
        // Neither the accepted claim nor the deferred conflict is delivered;
        // the actor stops and closes both queues.
        assert!(next(&mut p1).await.is_none());
        assert!(next(&mut p2).await.is_none());
        let events: i64 = store
            .db
            .query_one(
                "SELECT count(*) FROM atlas_events WHERE session_id=$1",
                &[&store.room],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(events, 0);
    }

    #[tokio::test]
    async fn rejection_without_open_batch_is_immediate() {
        let session = start(
            SessionState::new(Default::default()).unwrap(),
            None,
            Batching {
                max_events: 64,
                max_wait: Duration::from_secs(30),
            },
        )
        .unwrap();
        let mut p1 = player(&session, 1).await;
        session
            .send_command(1, command("claim", Some(999), None))
            .await
            .unwrap();
        let reply = tokio::time::timeout(Duration::from_millis(500), p1.recv())
            .await
            .expect("rejection waited for the batch window");
        assert!(matches!(reply, Some(ServerMessage::Error { .. })));
    }

    #[tokio::test]
    #[ignore = "requires isolated FORMICARIUM_TEST_DATABASE_URL"]
    async fn pool_spreads_rooms_and_keeps_a_single_owner() {
        let _guard = PG.lock().await;
        let name = format!("pool_{}", std::process::id());
        let short = std::time::Duration::from_millis(600);
        let (a, _) = open(&url(), Some(&name), 3, short).await.unwrap();
        // Rooms rotate over distinct connections.
        let picks: Vec<_> = (0..4).map(|_| a.pick()).collect();
        assert!(!Arc::ptr_eq(&picks[0], &picks[1]) && !Arc::ptr_eq(&picks[1], &picks[2]));
        assert!(Arc::ptr_eq(&picks[0], &picks[3]));
        // Extra connections see the server's schema.
        let tables: i64 = picks[1]
            .query_one("SELECT count(*) FROM atlas_rooms", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(tables, 0);
        // A live owner keeps a second server out.
        assert!(open(&url(), Some(&name), 3, short).await.is_err());

        // A stale extra connection of an earlier owner, simulated here by an
        // admin session holding the shared pool lock, also keeps it out.
        let (admin, connection) = tokio_postgres::connect(&url(), NoTls).await.unwrap();
        tokio::spawn(connection);
        let pool_key = lock_keys(Some(&name)).1;
        admin
            .execute(&format!("SELECT pg_advisory_lock_shared({pool_key})"), &[])
            .await
            .unwrap();
        // Losing the primary connection closes this server's extra ones.
        let pid: i32 = a
            .primary()
            .query_one("SELECT pg_backend_pid()", &[])
            .await
            .unwrap()
            .get(0);
        admin
            .execute("SELECT pg_terminate_backend($1)", &[&pid])
            .await
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        assert!(picks[1].query_one("SELECT 1", &[]).await.is_err());
        assert!(picks[2].query_one("SELECT 1", &[]).await.is_err());
        assert!(open(&url(), Some(&name), 3, short).await.is_err());
        admin
            .execute(
                &format!("SELECT pg_advisory_unlock_shared({pool_key})"),
                &[],
            )
            .await
            .unwrap();
        let (b, _) = open(&url(), Some(&name), 3, short).await.unwrap();
        drop(b);
        admin
            .batch_execute(&format!("DROP SCHEMA {name} CASCADE"))
            .await
            .unwrap();
    }

    #[tokio::test]
    #[ignore = "requires isolated FORMICARIUM_TEST_DATABASE_URL"]
    async fn schemas_isolate_worlds_in_one_database() {
        let _guard = PG.lock().await;
        let names = [
            format!("iso_a_{}", std::process::id()),
            format!("iso_b_{}", std::process::id()),
        ];
        // Both owners hold their schema's lock at the same time.
        let a = connect(&url(), Some(&names[0])).await.unwrap().0;
        let b = connect(&url(), Some(&names[1])).await.unwrap().0;
        let store = Store {
            db: a.clone(),
            room: "only_a".into(),
            checkpoint_every: 256,
            journal_retain: None,
            compacting: Default::default(),
        };
        store
            .create(
                &SessionState::new(Default::default()).unwrap(),
                r#"{"host":"","invitations":{},"sessions":{}}"#,
            )
            .await
            .unwrap();
        let count = |db: Arc<Pg>| async move {
            db.query_one("SELECT count(*) FROM atlas_rooms", &[])
                .await
                .unwrap()
                .get::<_, i64>(0)
        };
        assert_eq!((count(a.clone()).await, count(b.clone()).await), (1, 0));
        b.batch_execute(&format!(
            "DROP SCHEMA {} CASCADE; DROP SCHEMA {} CASCADE",
            names[0], names[1]
        ))
        .await
        .unwrap();
    }

    /// Prints the commit latency the server records; run with --nocapture.
    #[tokio::test]
    #[ignore = "requires isolated FORMICARIUM_TEST_DATABASE_URL"]
    async fn commit_time_does_not_grow_with_open_proposals() {
        let _guard = PG.lock().await;
        let store = store(&url(), "flat", u64::MAX).await;
        let mut state = SessionState::new(Default::default()).unwrap();
        store
            .create(&state, r#"{"host":"","invitations":{},"sessions":{}}"#)
            .await
            .unwrap();
        let mut samples = Vec::new();
        for _ in 0..1000 {
            let e = state.create_proposal(1, 2, 1).unwrap();
            let start = std::time::Instant::now();
            commit(&store, &mut state, e).await;
            samples.push(start.elapsed().as_secs_f64() * 1000.0);
        }
        let mean = |s: &[f64]| s.iter().sum::<f64>() / s.len() as f64;
        let (first, last) = (mean(&samples[..100]), mean(&samples[900..]));
        println!("commit ms: proposals 0-99 {first:.3}, proposals 900-999 {last:.3}");
        assert!(
            last < first * 3.0 + 2.0,
            "commit time grew with open proposals"
        );
    }
}

/// Versioned migrations applied after `001_rooms.sql`. Each runs with its
/// bookkeeping row in one implicit transaction, so an interrupted startup
/// leaves the schema either before or after the migration.
const MIGRATIONS: [(i32, &str); 1] = [(2, include_str!("../migrations/002_checkpoints.sql"))];

/// Default number of versions between full checkpoints.
pub(super) const DEFAULT_CHECKPOINT_EVERY: u64 = 256;

#[derive(Clone)]
pub(super) struct Store {
    pub db: Arc<Pg>,
    pub room: String,
    pub checkpoint_every: u64,
    /// Versions of journal kept behind the older full checkpoint when
    /// compacting; `None` keeps the whole journal.
    pub journal_retain: Option<u64>,
    /// Compaction state of this room: 0 idle, 1 running, 2 running with
    /// another checkpoint written meanwhile. Runs never overlap, and a request
    /// that arrives during a run makes it run again instead of being lost.
    pub compacting: Arc<AtomicU8>,
}

/// Delete journal rows up to a cut, only while a full checkpoint at or after
/// the cut exists. A row holds one committed batch, so it returns the number of
/// events removed. One statement: a crash leaves the journal untouched.
const PRUNE: &str = "WITH pruned AS (
        DELETE FROM atlas_events WHERE session_id=$1 AND version<=$2
        AND EXISTS (SELECT 1 FROM atlas_checkpoints c WHERE c.session_id=$1
                    AND c.version>=$2 AND c.state IS NOT NULL)
        RETURNING batch)
    SELECT coalesce(sum(json_array_length(batch::json)), 0)::bigint FROM pruned";

/// Outcome of one compaction attempt.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Compaction {
    /// Fewer than two full checkpoints, or nothing old enough to prune.
    Skipped,
    /// The older checkpoint replayed to the newer one; this many events went.
    Pruned(u64),
}

/// Result of restoring one room.
pub(super) struct Restored {
    pub state: SessionState,
    pub access: String,
    /// Checkpoints that failed validation and were skipped.
    pub rejected: u64,
    /// The room should be checkpointed before its actor starts.
    pub needs_checkpoint: bool,
    /// Journal events replayed on top of the restored checkpoint.
    pub replayed: u64,
}

fn error(e: tokio_postgres::Error) -> String {
    e.as_db_error()
        .map(|d| d.message().to_string())
        .unwrap_or_else(|| "database unavailable".into())
}

/// A schema name the server may create and select: lowercase, at most 48 bytes.
fn valid_schema(name: &str) -> bool {
    let mut chars = name.chars();
    name.len() <= 48
        && chars
            .next()
            .is_some_and(|c| c.is_ascii_lowercase() || c == '_')
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_')
}

/// Connect, take the ownership lock and migrate. With `schema`, the server
/// keeps its tables in that schema (created if missing) and the lock covers
/// only that schema, so several isolated worlds can share one database.
/// Database connections per server unless FORMICARIUM_DATABASE_POOL says otherwise.
pub(super) const DEFAULT_POOL: usize = 16;

/// Connect, take the ownership lock and migrate, with a single connection.
#[cfg(test)]
pub(super) async fn connect(url: &str, schema: Option<&str>) -> Result<(Arc<Pg>, u64), String> {
    let (pool, runs) = open(url, schema, 1, lock_wait()).await?;
    Ok((pool.primary(), runs))
}

/// How long startup waits for a previous owner's locks to go away.
pub(super) fn lock_wait() -> std::time::Duration {
    std::time::Duration::from_millis(
        std::env::var("FORMICARIUM_LOCK_WAIT_MS")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(15_000),
    )
}

/// Advisory lock keys: the primary connection holds `owner` exclusively; every
/// extra pool connection holds `pool` shared.
fn lock_keys(schema: Option<&str>) -> (String, String) {
    match schema {
        None => ("6420019".into(), "6420020".into()),
        Some(name) => (
            format!("hashtext('atlas:{name}')"),
            format!("hashtext('atlas-pool:{name}')"),
        ),
    }
}

/// Retry `sql` (returning one boolean) until it is true or `deadline` passes.
async fn acquire(db: &Pg, sql: &str, deadline: std::time::Instant) -> Result<(), String> {
    loop {
        if db
            .query_one(sql, &[])
            .await
            .map_err(error)?
            .get::<_, bool>(0)
        {
            return Ok(());
        }
        if std::time::Instant::now() >= deadline {
            return Err("another Atlas server owns this database".into());
        }
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
}

/// Database connections of one server. Each room is pinned to one connection,
/// so its commits stay in order; different rooms commit in parallel instead of
/// queueing on a single backend.
pub(super) struct Pool {
    conns: Vec<Arc<Pg>>,
    next: std::sync::atomic::AtomicUsize,
}

impl Pool {
    /// The connection holding the ownership lock.
    pub fn primary(&self) -> Arc<Pg> {
        self.conns[0].clone()
    }

    /// The connection for a new or restored room, in rotation.
    pub fn pick(&self) -> Arc<Pg> {
        let i = self.next.fetch_add(1, Ordering::Relaxed);
        self.conns[i % self.conns.len()].clone()
    }

    pub fn len(&self) -> usize {
        self.conns.len()
    }
}

/// Open `size` connections, take ownership and migrate.
///
/// Ownership must cover every connection, not only the one holding the lock:
/// otherwise a new server could start while an older server's extra
/// connections still write. So the primary takes the owner lock, then waits
/// until it can take the pool lock exclusively (no extra connection of an
/// earlier owner is alive) and releases it; each extra connection then holds
/// the pool lock shared. If the primary connection is lost, the extra
/// connections are closed at once, so the server stops writing.
pub(super) async fn open(
    url: &str,
    schema: Option<&str>,
    size: usize,
    wait: std::time::Duration,
) -> Result<(Pool, u64), String> {
    if schema.is_some_and(|name| !valid_schema(name)) {
        return Err("invalid FORMICARIUM_DATABASE_SCHEMA".into());
    }
    let (owner, pool_key) = lock_keys(schema);
    let extras: Arc<std::sync::Mutex<Option<Vec<tokio::task::AbortHandle>>>> =
        Arc::new(std::sync::Mutex::new(Some(Vec::new())));
    let (db, connection) = tokio_postgres::connect(url, NoTls).await.map_err(error)?;
    let watched = extras.clone();
    tokio::spawn(async move {
        let _ = connection.await;
        // `None` marks the primary as lost, so later extras are closed too.
        for handle in watched.lock().unwrap().take().unwrap_or_default() {
            handle.abort();
        }
    });
    // After a crash, PostgreSQL may keep the previous backends (and their
    // advisory locks) alive until it notices the dead client. Wait a bounded
    // time instead of failing the restart; a live owner still blocks startup.
    let deadline = std::time::Instant::now() + wait;
    acquire(
        &db,
        &format!("SELECT pg_try_advisory_lock({owner})"),
        deadline,
    )
    .await?;
    acquire(
        &db,
        &format!("SELECT pg_try_advisory_lock({pool_key}) AND pg_advisory_unlock({pool_key})"),
        deadline,
    )
    .await?;
    let mut conns = vec![Arc::new(db)];
    for _ in 1..size {
        let (extra, connection) = tokio_postgres::connect(url, NoTls).await.map_err(error)?;
        let task = tokio::spawn(async move {
            let _ = connection.await;
        });
        match extras.lock().unwrap().as_mut() {
            Some(handles) => handles.push(task.abort_handle()),
            None => {
                task.abort();
                return Err("primary database connection lost".into());
            }
        }
        let shared = extra
            .query_one(
                &format!("SELECT pg_try_advisory_lock_shared({pool_key})"),
                &[],
            )
            .await
            .map_err(error)?
            .get::<_, bool>(0);
        if !shared {
            return Err("another Atlas server owns this database".into());
        }
        if let Some(name) = schema {
            extra
                .batch_execute(&format!("SET search_path TO {name}"))
                .await
                .map_err(error)?;
        }
        conns.push(Arc::new(extra));
    }
    let db = conns[0].clone();
    if let Some(name) = schema {
        db.batch_execute(&format!(
            "CREATE SCHEMA IF NOT EXISTS {name}; SET search_path TO {name}"
        ))
        .await
        .map_err(error)?;
    }
    db.batch_execute(include_str!("../migrations/001_rooms.sql"))
        .await
        .map_err(error)?;
    db.batch_execute(
        "CREATE TABLE IF NOT EXISTS atlas_migrations (version integer PRIMARY KEY);
         INSERT INTO atlas_migrations VALUES (1) ON CONFLICT DO NOTHING",
    )
    .await
    .map_err(error)?;
    for (version, sql) in MIGRATIONS {
        let applied = db
            .query_opt(
                "SELECT 1 FROM atlas_migrations WHERE version=$1",
                &[&version],
            )
            .await
            .map_err(error)?
            .is_some();
        if !applied {
            db.batch_execute(&format!(
                "{sql}\nINSERT INTO atlas_migrations VALUES ({version});"
            ))
            .await
            .map_err(error)?;
        }
    }
    let runs:i64=db.query_one("INSERT INTO atlas_runs VALUES(true,1) ON CONFLICT(id) DO UPDATE SET starts=atlas_runs.starts+1 RETURNING starts",&[]).await.map_err(error)?.get(0);
    let pool = Pool {
        conns,
        next: Default::default(),
    };
    Ok((pool, (runs - 1) as u64))
}

fn audit(state: &SessionState) -> String {
    let mut a = state.audit();
    a.slow_evictions = 0;
    serde_json::to_string(&a).unwrap()
}

/// Everything needed to rebuild a room without its earlier journal. The world
/// and economy reuse their own checksummed canonical formats.
#[derive(Serialize, Deserialize)]
struct Snapshot {
    format: u8,
    version: u64,
    world: String,
    economy: String,
    levels: Vec<u64>,
    stockpiles: BTreeMap<u32, i64>,
    proposals: Vec<ProposalView>,
    next_proposal_id: u64,
}

fn snapshot(state: &SessionState) -> String {
    serde_json::to_string(&Snapshot {
        format: 1,
        version: state.version,
        world: state.world.to_text(),
        economy: state.economy.to_canonical(),
        levels: state.levels.clone(),
        stockpiles: state.stockpiles.iter().map(|(k, v)| (*k, *v)).collect(),
        proposals: state.proposals_view(),
        next_proposal_id: state.next_proposal_id,
    })
    .unwrap()
}

/// Canonical text without the lines a game is allowed to change.
fn static_lines<'a>(text: &'a str, mutable: &[&str]) -> Vec<&'a str> {
    text.lines()
        .filter(|line| !mutable.iter().any(|prefix| line.starts_with(prefix)))
        .collect()
}

/// Rebuild a room from a snapshot, rejecting anything that the room's
/// configuration could not have produced. The caller still compares the
/// resulting audit with the checkpoint's stored audit.
fn from_snapshot(config: SessionConfig, text: &str) -> Result<SessionState, String> {
    let snap: Snapshot = serde_json::from_str(text).map_err(|_| "invalid checkpoint")?;
    if snap.format != 1 {
        return Err("unsupported checkpoint format".into());
    }
    let mut state = SessionState::new(config)?;
    let world = World::from_text(&snap.world).map_err(|_| "invalid checkpoint world")?;
    let fresh = state.world.to_text();
    let restored = world.to_text();
    if static_lines(&restored, &["owners", "checksum"])
        != static_lines(&fresh, &["owners", "checksum"])
        || world
            .owners()
            .iter()
            .flatten()
            .any(|owner| !state.realms.contains_key(owner))
    {
        return Err("checkpoint world does not match the room".into());
    }
    let economy = settlement::State::from_canonical(&snap.economy)
        .map_err(|_| "invalid checkpoint economy")?;
    let fresh = state.economy.to_canonical();
    let restored = economy.to_canonical();
    if restored.lines().nth(1) != fresh.lines().nth(1)
        || economy.settlements.len() != state.realms.len()
        || !economy.ledger.is_empty()
    {
        return Err("checkpoint economy does not match the room".into());
    }
    let mut players: Vec<u32> = state.stockpiles.keys().copied().collect();
    players.sort_unstable();
    if snap.levels.len() != state.levels.len()
        || !snap.stockpiles.keys().copied().eq(players)
        || snap.stockpiles.values().any(|value| *value < 0)
        || snap.proposals.len() > 1024
    {
        return Err("checkpoint balances do not match the room".into());
    }
    let mut proposals = BTreeMap::new();
    for p in snap.proposals {
        let valid = p.id > 0
            && p.id < snap.next_proposal_id
            && p.from != p.to
            && p.amount > 0
            && snap.stockpiles.contains_key(&p.from)
            && snap.stockpiles.contains_key(&p.to);
        let proposal = Proposal {
            id: p.id,
            from: p.from,
            to: p.to,
            amount: p.amount,
        };
        if !valid || proposals.insert(p.id, proposal).is_some() {
            return Err("invalid checkpoint proposal".into());
        }
    }
    state.world = world;
    state.economy = economy;
    state.levels = snap.levels;
    state.stockpiles = snap.stockpiles.into_iter().collect();
    state.pending_proposals = proposals;
    state.next_proposal_id = snap.next_proposal_id;
    state.version = snap.version;
    Ok(state)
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
                "WITH room AS (
                    INSERT INTO atlas_rooms (session_id, config, version, access_state)
                    VALUES ($1, $2, 0, $3) RETURNING session_id)
                INSERT INTO atlas_checkpoints (session_id, version, state, audit)
                SELECT session_id, 0, $4, $5 FROM room",
                &[
                    &self.room,
                    &config,
                    &access,
                    &snapshot(state),
                    &audit(state),
                ],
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

    /// Replay journal batches after `state.version` up to `until`; returns
    /// the number of events applied.
    async fn replay_until(&self, state: &mut SessionState, until: u64) -> Result<u64, String> {
        let start = state.version;
        let rows = self
            .db
            .query_raw(
                "SELECT version,batch FROM atlas_events
                 WHERE session_id=$1 AND version>$2 AND version<=$3 ORDER BY version",
                [
                    &self.room as &(dyn tokio_postgres::types::ToSql + Sync),
                    &(state.version as i64),
                    &(until as i64),
                ],
            )
            .await
            .map_err(error)?;
        tokio::pin!(rows);
        while let Some(row) = rows.next().await {
            let row = row.map_err(error)?;
            replay(
                state,
                serde_json::from_str(row.get(1)).map_err(|_| "invalid journal")?,
            )?;
            if row.get::<_, i64>(0) != state.version as i64 {
                return Err("journal gap".into());
            }
        }
        if state.version != until {
            return Err("journal gap".into());
        }
        Ok(state.version - start)
    }

    /// Rebuild a room from its newest valid checkpoint plus later events.
    /// Invalid snapshots are skipped, falling back to older ones and finally
    /// to the deterministic genesis state. A journal gap or a migrated audit
    /// that replay does not reproduce stops startup.
    pub async fn restore(&self, config: SessionConfig) -> Result<Restored, String> {
        let row = self
            .db
            .query_one(
                "SELECT config,version,access_state FROM atlas_rooms WHERE session_id=$1",
                &[&self.room],
            )
            .await
            .map_err(error)?;
        if row.get::<_, String>(0) != serde_json::to_string(&config).unwrap() {
            return Err(format!("configuration mismatch for {}", self.room));
        }
        let head = row.get::<_, i64>(1) as u64;
        let checkpoints = self
            .db
            .query(
                "SELECT version,state,audit FROM atlas_checkpoints
                 WHERE session_id=$1 AND version<=$2 ORDER BY version DESC",
                &[&self.room, &(head as i64)],
            )
            .await
            .map_err(error)?;
        let mut rejected = 0;
        let mut base = None;
        for checkpoint in checkpoints {
            let version = checkpoint.get::<_, i64>(0) as u64;
            let text: Option<String> = checkpoint.get(1);
            let legacy = text.is_none();
            let loaded = match text {
                Some(text) => from_snapshot(config.clone(), &text),
                None => match SessionState::new(config.clone()) {
                    Ok(mut state) => self.replay_until(&mut state, version).await.map(|_| state),
                    Err(e) => Err(e),
                },
            }
            .and_then(|state| {
                if state.version == version && audit(&state) == checkpoint.get::<_, String>(2) {
                    Ok(state)
                } else {
                    Err("checkpoint audit mismatch".into())
                }
            });
            match loaded {
                Ok(mut state) => {
                    state.checkpoint_version = version;
                    base = Some((state, legacy));
                    break;
                }
                // A migrated audit-only checkpoint is checked by replaying the
                // journal: a mismatch means replay diverged from the recorded
                // live state, which must stop startup as it did before.
                Err(e) if legacy => {
                    return Err(format!(
                        "room {}: legacy audit at version {version}: {e}",
                        self.room
                    ));
                }
                Err(e) => {
                    eprintln!(
                        "room {}: checkpoint at version {version} rejected: {e}",
                        self.room
                    );
                    rejected += 1;
                }
            }
        }
        let (mut state, full) = match base {
            Some((state, legacy)) => (state, !legacy),
            None => (SessionState::new(config)?, false),
        };
        let replayed = self.replay_until(&mut state, head).await?;
        let needs_checkpoint = !full
            || rejected > 0
            || state.version - state.checkpoint_version >= self.checkpoint_every;
        Ok(Restored {
            state,
            access: row.get(2),
            rejected,
            needs_checkpoint,
            replayed,
        })
    }

    /// Commit the pending events. Every `checkpoint_every` versions the same
    /// statement also writes a full checkpoint and drops checkpoints older
    /// than the previous one. Returns the checkpointed version, if any.
    pub async fn commit(&self, state: &SessionState, previous: u64) -> Result<Option<u64>, String> {
        let batch =
            serde_json::to_string(&state.pending.iter().map(|v| &v.event).collect::<Vec<_>>())
                .unwrap();
        let version = state.version as i64;
        let checkpoint = state.version - state.checkpoint_version >= self.checkpoint_every;
        let n = if checkpoint {
            self.db
                .query_one(
                    "WITH changed AS (
                        UPDATE atlas_rooms SET version=$2 WHERE session_id=$1 AND version=$3
                        RETURNING session_id),
                    event AS (INSERT INTO atlas_events SELECT session_id,$2,$4 FROM changed),
                    checkpoint AS (
                        INSERT INTO atlas_checkpoints SELECT session_id,$2,$5,$6 FROM changed
                        ON CONFLICT (session_id,version)
                        DO UPDATE SET state=EXCLUDED.state, audit=EXCLUDED.audit),
                    pruned AS (
                        DELETE FROM atlas_checkpoints c USING changed
                        WHERE c.session_id=changed.session_id AND c.version<$7)
                    SELECT count(*) FROM changed",
                    &[
                        &self.room,
                        &version,
                        &(previous as i64),
                        &batch,
                        &snapshot(state),
                        &audit(state),
                        &(state.checkpoint_version as i64),
                    ],
                )
                .await
                .map_err(error)?
                .get::<_, i64>(0) as u64
        } else {
            self.db
                .execute(
                    "WITH changed AS (
                        UPDATE atlas_rooms SET version=$2 WHERE session_id=$1 AND version=$3
                        RETURNING session_id)
                    INSERT INTO atlas_events SELECT session_id,$2,$4 FROM changed",
                    &[&self.room, &version, &(previous as i64), &batch],
                )
                .await
                .map_err(error)?
        };
        if n != 1 {
            return Err("stale room version".into());
        }
        Ok(checkpoint.then_some(state.version))
    }

    /// Write a full checkpoint at the room's current, already committed version.
    pub async fn checkpoint(&self, state: &SessionState) -> Result<(), String> {
        let n: i64 = self
            .db
            .query_one(
                "WITH room AS (
                    SELECT session_id FROM atlas_rooms WHERE session_id=$1 AND version=$2),
                checkpoint AS (
                    INSERT INTO atlas_checkpoints SELECT session_id,$2,$3,$4 FROM room
                    ON CONFLICT (session_id,version)
                    DO UPDATE SET state=EXCLUDED.state, audit=EXCLUDED.audit),
                pruned AS (
                    DELETE FROM atlas_checkpoints c USING room
                    WHERE c.session_id=room.session_id AND c.version<$5)
                SELECT count(*) FROM room",
                &[
                    &self.room,
                    &(state.version as i64),
                    &snapshot(state),
                    &audit(state),
                    &(state.checkpoint_version as i64),
                ],
            )
            .await
            .map_err(error)?
            .get(0);
        if n != 1 {
            return Err("stale room version".into());
        }
        Ok(())
    }

    /// Prune journal events behind the older of the two newest full
    /// checkpoints, after proving that it replays to the newer one.
    ///
    /// The newer checkpoint's audit was taken from the live room, so a match
    /// verifies both the older snapshot and every event between them. The
    /// delete is one statement that only runs while a full checkpoint at or
    /// after the cut still exists, so the room always stays restorable;
    /// concurrent commits only add versions above the head and are unaffected.
    pub async fn compact(&self, config: &SessionConfig) -> Result<Compaction, String> {
        let Some(retain) = self.journal_retain else {
            return Ok(Compaction::Skipped);
        };
        let rows = self
            .db
            .query(
                "SELECT version,state,audit FROM atlas_checkpoints
                 WHERE session_id=$1 AND state IS NOT NULL ORDER BY version DESC LIMIT 2",
                &[&self.room],
            )
            .await
            .map_err(error)?;
        let [newer, older] = rows.as_slice() else {
            return Ok(Compaction::Skipped);
        };
        let older_version = older.get::<_, i64>(0) as u64;
        let cut = older_version.saturating_sub(retain);
        let oldest: Option<i64> = self
            .db
            .query_one(
                "SELECT min(version) FROM atlas_events WHERE session_id=$1",
                &[&self.room],
            )
            .await
            .map_err(error)?
            .get(0);
        if cut == 0 || oldest.is_none_or(|v| v as u64 > cut) {
            return Ok(Compaction::Skipped);
        }
        let mut state = from_snapshot(config.clone(), older.get(1))?;
        if state.version != older_version || audit(&state) != older.get::<_, String>(2) {
            return Err("older checkpoint does not match its audit".into());
        }
        self.replay_until(&mut state, newer.get::<_, i64>(0) as u64)
            .await?;
        if audit(&state) != newer.get::<_, String>(2) {
            return Err("journal does not replay to the newer checkpoint".into());
        }
        let pruned: i64 = self
            .db
            .query_one(PRUNE, &[&self.room, &(cut as i64)])
            .await
            .map_err(error)?
            .get(0);
        Ok(Compaction::Pruned(pruned as u64))
    }

    /// Run `compact` in the background unless one is already running.
    pub fn spawn_compaction(&self, config: SessionConfig, metrics: Arc<lobby::Metrics>) {
        if self.journal_retain.is_none() || self.compacting.swap(2, Ordering::AcqRel) != 0 {
            return; // a running compaction will run again
        }
        let store = self.clone();
        tokio::spawn(async move {
            loop {
                store.compacting.store(1, Ordering::Release);
                match store.compact(&config).await {
                    Ok(Compaction::Pruned(n)) => {
                        metrics.add("compactions_total", 1);
                        metrics.add("journal_pruned_events_total", n);
                    }
                    Ok(Compaction::Skipped) => {}
                    Err(e) => {
                        eprintln!("room {}: compaction refused: {e}", store.room);
                        metrics.add("compaction_failures_total", 1);
                    }
                }
                if store
                    .compacting
                    .compare_exchange(1, 0, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    break;
                }
            }
        });
    }
}
