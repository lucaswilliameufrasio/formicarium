use std::env;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use kyber_client::{Delivery, Edit, LiveClient, Snapshot, SubscriptionOptions};
use tokio::time::timeout;
use tokio_postgres::{Client, NoTls};

const DEFAULT_URL: &str = "postgres://postgres:local-demo@127.0.0.1:55481/lab";

type TestResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

async fn connect_plain(url: &str) -> TestResult<Client> {
    let (client, connection) = tokio_postgres::connect(url, NoTls).await?;
    tokio::spawn(async move {
        let _ = connection.await;
    });
    Ok(client)
}

fn snapshot_values(snapshot: &Snapshot) -> Vec<Vec<Option<String>>> {
    snapshot.rows.iter().map(|row| row.values.clone()).collect()
}

async fn select_rows(client: &Client, table: &str) -> TestResult<Vec<Vec<Option<String>>>> {
    let sql = format!("select id::text as id, value::text as value from {table} order by id");
    let rows = client.query(sql.as_str(), &[]).await?;
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        out.push(vec![
            row.try_get::<_, Option<String>>(0)?,
            row.try_get::<_, Option<String>>(1)?,
        ]);
    }
    Ok(out)
}

fn apply_edits(rows: &mut Vec<Vec<Option<String>>>, edits: &[Edit]) {
    for edit in edits {
        match edit {
            Edit::Remove { index } => {
                rows.remove(*index);
            }
            Edit::Add { index, row } => {
                rows.insert(*index, row.values.clone());
            }
            Edit::Move { from, to } => {
                let row = rows.remove(*from);
                rows.insert(*to, row);
            }
        }
    }
}

async fn wait_for_delivery(
    subscription: &mut kyber_client::LiveSubscription,
    expected: &[Vec<Option<String>>],
    previous: &mut Vec<Vec<Option<String>>>,
    wait: Duration,
) -> TestResult<Delivery> {
    let deadline = tokio::time::Instant::now() + wait;
    loop {
        let remaining = deadline
            .checked_duration_since(tokio::time::Instant::now())
            .ok_or("timed out waiting for live delivery")?;
        let next = timeout(remaining, subscription.next())
            .await
            .map_err(|_| "timed out waiting for live delivery")?
            .ok_or("subscription stream ended before expected delivery")??;
        let mut applied = previous.clone();
        apply_edits(&mut applied, &next.edits);
        assert_eq!(
            applied,
            snapshot_values(&next.snapshot),
            "ordered edits did not reproduce the delivered snapshot"
        );
        let actual = snapshot_values(&next.snapshot);
        if actual == expected {
            *previous = actual;
            return Ok(next);
        }
        *previous = actual;
    }
}

async fn exercise(db: &Client, url: &str, table: &str) -> TestResult<()> {
    let client = LiveClient::connect(url).await?;
    let query = format!("select id, value from {table} order by id");
    let mut subscription = client
        .subscribe_with(
            query,
            Vec::new(),
            SubscriptionOptions::new().key_columns(["id"]),
        )
        .await?;

    let initial = subscription.initial_snapshot().clone();
    assert_eq!(
        initial
            .columns
            .iter()
            .map(|column| column.name.as_str())
            .collect::<Vec<_>>(),
        vec!["id", "value"]
    );
    assert_eq!(snapshot_values(&initial), select_rows(db, table).await?);
    let keyed = initial.keyed()?;
    assert_eq!(keyed.len(), 2);
    let first_key = vec![Some("1".to_string())];
    assert_eq!(
        keyed[&first_key].get(&initial.columns, "value"),
        Some(&Some("10".to_string()))
    );

    let mut previous = snapshot_values(&initial);

    db.batch_execute(&format!(
        "begin;\
         update {table} set value = 11 where id = 1;\
         delete from {table} where id = 2;\
         insert into {table} (id, value) values (3, 30);\
         commit;"
    ))
    .await?;
    let expected = select_rows(db, table).await?;
    let delivery = wait_for_delivery(
        &mut subscription,
        &expected,
        &mut previous,
        Duration::from_secs(20),
    )
    .await?;
    assert!(!delivery.resynced);
    assert!(!delivery.edits.is_empty());

    db.batch_execute(&format!(
        "update {table} set value = value + 100 where id in (1, 3)"
    ))
    .await?;
    let expected = select_rows(db, table).await?;
    let delivery = wait_for_delivery(
        &mut subscription,
        &expected,
        &mut previous,
        Duration::from_secs(20),
    )
    .await?;
    assert!(!delivery.resynced);
    assert!(!delivery.edits.is_empty());

    subscription.unsubscribe().await?;
    client.close().await?;
    Ok(())
}

#[tokio::test]
#[ignore = "terminates the Kyber worker in the isolated loopback lab on port 55484"]
async fn worker_restart_restores_live_updates() -> TestResult<()> {
    // Never inherit an application URL for a disruptive test.
    let url = "postgres://postgres:local-demo@127.0.0.1:55484/lab";
    let db = connect_plain(url).await?;
    let table = format!("recovery_{}", std::process::id());
    db.batch_execute(&format!(
        "create table {table} (id int primary key, value bigint);
         insert into {table} values (1, 10)"
    ))
    .await?;
    let result = timeout(Duration::from_secs(20), async {
        let client = LiveClient::connect(url).await?;
        let mut sub = client
            .subscribe_with(
                format!("select id, value from {table} order by id"),
                vec![],
                SubscriptionOptions::new().key_columns(["id"]),
            )
            .await?;
        let before = snapshot_values(sub.initial_snapshot());
        assert_eq!(before, select_rows(&db, &table).await?);
        let killed: bool = db
            .query_one(
                "select pg_terminate_backend((s->>'worker')::int, 2000)
             from (select kyber.server()::json as s) lab
             where (s->>'subscriptions')::int = 1 and (s->>'worker')::int > 0",
                &[],
            )
            .await?
            .try_get(0)?;
        assert!(killed);
        let recovered = sub.next().await.ok_or("lost subscription on restart")??;
        assert!(recovered.resynced);
        assert_eq!(snapshot_values(&recovered.snapshot), before);
        db.batch_execute(&format!("update {table} set value = 20"))
            .await?;
        let update = sub.next().await.ok_or("lost stream after resync")??;
        assert!(!update.resynced);
        assert!(!update.edits.is_empty());
        assert_eq!(
            snapshot_values(&update.snapshot),
            select_rows(&db, &table).await?
        );
        sub.unsubscribe().await?;
        client.close().await?;
        Ok::<(), Box<dyn std::error::Error + Send + Sync>>(())
    })
    .await;
    db.batch_execute(&format!("drop table {table}")).await?;
    result?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pg19_live_query_matches_select_opt_in() -> TestResult<()> {
    if env::var("KYBER_INTEGRATION").as_deref() != Ok("1") {
        return Ok(());
    }
    let url = env::var("KYBER_TEST_DATABASE_URL")
        .ok()
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| DEFAULT_URL.to_string());
    let db = connect_plain(&url).await?;
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos();
    let table = format!("fm_kyber_client_{}_{}", std::process::id(), nanos);
    db.batch_execute(&format!(
        "create table {table} (id integer primary key, value bigint not null);\
         insert into {table} (id, value) values (1, 10), (2, 20);"
    ))
    .await?;
    let result = exercise(&db, &url, &table).await;
    let cleanup = db
        .batch_execute(&format!("drop table if exists {table}"))
        .await;
    result?;
    cleanup?;
    Ok(())
}
