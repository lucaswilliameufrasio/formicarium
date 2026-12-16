use std::env;
use std::io::{self, Write};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde_json::Value;
use tokio::time::timeout;
use tokio_postgres::{Client, NoTls, Row};

const DEFAULT_DATABASE_URL: &str = "postgres://postgres:local-demo@127.0.0.1:55481/lab";
const WARMUPS: usize = 20;
const SAMPLES: usize = 100;
const READ_WAIT_MS: i32 = 500;
const OBSERVE_TIMEOUT: Duration = Duration::from_secs(10);
const INITIAL_TIMEOUT: Duration = Duration::from_secs(30);

const SUBSCRIBE_SQL: &str =
    "select id, epoch, lease from kyber.subscribe($1, $2, $3::text[], $4::text[], null::regrole)";
const NEXT_SQL: &str = "select seq, sub, body from kyber.next($1, $2, $3, $4)";
const UNSUBSCRIBE_SQL: &str = "select kyber.unsubscribe($1)";

type Result<T> = std::result::Result<T, String>;

#[derive(Debug, Default)]
struct RowState {
    rows: Vec<Vec<Option<String>>>,
}

impl RowState {
    fn contains(&self, id: &str, value: i64) -> bool {
        let expected = value.to_string();
        self.rows.iter().any(|row| {
            row.len() >= 2
                && row[0].as_deref() == Some(id)
                && row[1].as_deref() == Some(expected.as_str())
        })
    }
}

fn parse_row(value: &Value) -> Result<Vec<Option<String>>> {
    let cols = value
        .as_array()
        .ok_or_else(|| "row is not an array".to_string())?;
    cols.iter()
        .map(|cell| match cell {
            Value::Null => Ok(None),
            Value::String(text) => Ok(Some(text.clone())),
            _ => Err("row value is not string or null".to_string()),
        })
        .collect()
}

fn parse_rows(value: &Value) -> Result<Vec<Vec<Option<String>>>> {
    let rows = value
        .as_array()
        .ok_or_else(|| "rows is not an array".to_string())?;
    rows.iter().map(parse_row).collect()
}

fn row_index(value: Option<&Value>, label: &str) -> Result<usize> {
    let value = value.ok_or_else(|| format!("{label} missing index"))?;
    value
        .as_u64()
        .and_then(|index| usize::try_from(index).ok())
        .ok_or_else(|| format!("{label} has invalid index: {value}"))
}

fn process_sub_body(state: &mut RowState, body: &str, expected_value: i64) -> Result<(bool, bool)> {
    let value: Value =
        serde_json::from_str(body).map_err(|err| format!("invalid body JSON: {err}"))?;
    if let Some(error) = value.get("error") {
        return Err(format!("kyber subscription error: {error}"));
    }
    if value.get("warning").is_some() {
        return Ok((false, false));
    }
    let continues = value
        .get("continues")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if let Some(rows) = value.get("rows") {
        state.rows = parse_rows(rows)?;
    } else if let Some(edits) = value.get("edits") {
        let edits = edits
            .as_array()
            .ok_or_else(|| "edits is not an array".to_string())?;
        for edit in edits {
            let edit = edit
                .as_array()
                .ok_or_else(|| "edit is not an array".to_string())?;
            let kind = edit
                .first()
                .and_then(Value::as_str)
                .ok_or_else(|| "edit missing kind".to_string())?;
            match kind {
                "r" => {
                    let index = row_index(edit.get(1), "remove")?;
                    if index >= state.rows.len() {
                        return Err(format!("remove index {index} out of range"));
                    }
                    state.rows.remove(index);
                }
                "a" => {
                    let index = row_index(edit.get(1), "add")?;
                    if index > state.rows.len() {
                        return Err(format!("add index {index} out of range"));
                    }
                    let row = parse_row(edit.get(2).ok_or_else(|| "add missing row".to_string())?)?;
                    state.rows.insert(index, row);
                }
                "m" => {
                    let from = row_index(edit.get(1), "move from")?;
                    let to = row_index(edit.get(2), "move to")?;
                    if from >= state.rows.len() {
                        return Err(format!("move from index {from} out of range"));
                    }
                    let row = state.rows.remove(from);
                    if to > state.rows.len() {
                        return Err(format!("move to index {to} out of range"));
                    }
                    state.rows.insert(to, row);
                }
                other => return Err(format!("unknown edit kind: {other}")),
            }
        }
    }
    Ok((continues, state.contains("1", expected_value)))
}

fn check_notice(body: &str) -> Result<()> {
    let value: Value =
        serde_json::from_str(body).map_err(|err| format!("invalid notice JSON: {err}"))?;
    if let Some(failed) = value.get("failed") {
        return Err(format!("kyber channel failed: {failed}"));
    }
    if value.get("expired").is_some() {
        return Err("kyber subscription expired".to_string());
    }
    if value.get("waiting").is_some() || value.get("ahead").is_some() {
        return Ok(());
    }
    if let Some(epoch) = value.get("epoch") {
        return Err(format!("kyber worker epoch changed: {epoch}"));
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn wait_until_observed(
    client: &Client,
    channel: i64,
    sub_id: i64,
    epoch: i64,
    after: &mut i64,
    state: &mut RowState,
    expected_value: i64,
    limit: Duration,
) -> Result<()> {
    let future = async {
        let mut observed = false;
        let mut pending = false;
        loop {
            let after_arg = *after;
            let wait_ms = READ_WAIT_MS;
            let rows: Vec<Row> = client
                .query(NEXT_SQL, &[&channel, &after_arg, &wait_ms, &epoch])
                .await
                .map_err(|err| format!("kyber.next failed: {err}"))?;
            for row in rows {
                let seq: i64 = row.get(0);
                let sub: i64 = row.get(1);
                let body: String = row.get(2);
                // Reset notices can carry sequence zero even after data was delivered.
                if sub == 0 {
                    check_notice(&body)?;
                    continue;
                }
                if seq <= *after {
                    continue;
                }
                *after = seq;
                match sub {
                    sub if sub == sub_id => {
                        let (continues, just_observed) =
                            process_sub_body(state, &body, expected_value)?;
                        observed = just_observed && state.rows.len() == 1;
                        pending = continues;
                    }
                    -1 => {}
                    -2 => {
                        return Err("unexpected alias body for single subscription".to_string());
                    }
                    other => return Err(format!("unexpected sub id: {other}")),
                }
            }
            if observed && !pending {
                return Ok(());
            }
        }
    };
    timeout(limit, future)
        .await
        .map_err(|_| format!("timeout waiting for value {expected_value}"))?
}

fn random_channel() -> i64 {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64;
    let pid = u64::from(std::process::id());
    let mixed = nanos ^ pid.wrapping_mul(0x9E37_79B9_7F4A_7C15);
    let channel = mixed & 0x7FFF_FFFF_FFFF_FFFF;
    if channel == 0 { 1 } else { channel as i64 }
}

async fn connect(url: &str) -> Result<Client> {
    let (client, connection) = tokio_postgres::connect(url, NoTls)
        .await
        .map_err(|err| format!("connect failed: {err}"))?;
    tokio::spawn(async move {
        if let Err(err) = connection.await {
            eprintln!("postgres connection error: {err}");
        }
    });
    Ok(client)
}

async fn load_settings(client: &Client) -> Result<Vec<String>> {
    let tz_row = client
        .query_one("show timezone", &[])
        .await
        .map_err(|err| format!("show timezone failed: {err}"))?;
    let timezone: String = tz_row.get(0);
    let ds_row = client
        .query_one("show datestyle", &[])
        .await
        .map_err(|err| format!("show datestyle failed: {err}"))?;
    let datestyle: String = ds_row.get(0);
    Ok(vec![
        "TimeZone".to_string(),
        timezone,
        "DateStyle".to_string(),
        datestyle,
        "kyber.deliver_together".to_string(),
        "off".to_string(),
    ])
}

async fn run() -> Result<()> {
    let url = env::var("DATABASE_URL")
        .ok()
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| DEFAULT_DATABASE_URL.to_string());
    let db = connect(&url).await?;
    let proto = connect(&url).await?;

    let channel = random_channel();
    let table = format!("fm_probe_{channel}");
    db.batch_execute(&format!(
        "create table {table} (id integer primary key, value bigint not null); \
         insert into {table} (id, value) values (1, 0);"
    ))
    .await
    .map_err(|err| format!("setup failed: {err}"))?;

    let result = measure(&db, &proto, channel, &table).await;
    db.batch_execute(&format!("drop table {table}"))
        .await
        .map_err(|err| format!("cleanup failed: {err}"))?;
    result
}

async fn measure(db: &Client, proto: &Client, channel: i64, table: &str) -> Result<()> {
    let settings = load_settings(proto).await?;
    let params: Vec<String> = Vec::new();
    let query = format!("select id, value from {table} where id = 1");
    let update = format!("update {table} set value = $1 where id = 1 returning id, value");
    let sub_row = proto
        .query_one(SUBSCRIBE_SQL, &[&channel, &query, &params, &settings])
        .await
        .map_err(|err| format!("kyber.subscribe failed: {err}"))?;
    let sub_id: i64 = sub_row.get(0);
    let epoch: i64 = sub_row.get(1);
    let _lease: i64 = sub_row.get(2);

    let benchmark = async {
        let mut after = 0_i64;
        let mut state = RowState::default();
        wait_until_observed(
            proto,
            channel,
            sub_id,
            epoch,
            &mut after,
            &mut state,
            0,
            INITIAL_TIMEOUT,
        )
        .await?;

        let mut samples = Vec::with_capacity(SAMPLES);
        for iteration in 0..(WARMUPS + SAMPLES) {
            let value = (iteration + 1) as i64;
            let started = Instant::now();
            let updated = db
                .query_one(&update, &[&value])
                .await
                .map_err(|err| format!("update {value} failed: {err}"))?;
            let returned_id: i32 = updated.get(0);
            let returned_value: i64 = updated.get(1);
            if returned_id != 1 || returned_value != value {
                return Err(format!(
                    "update returned id={returned_id}, value={returned_value}; expected 1, {value}"
                ));
            }
            wait_until_observed(
                proto,
                channel,
                sub_id,
                epoch,
                &mut after,
                &mut state,
                value,
                OBSERVE_TIMEOUT,
            )
            .await?;
            let micros = started.elapsed().as_micros();
            if iteration >= WARMUPS {
                samples.push(micros);
            }
        }
        Ok::<Vec<u128>, String>(samples)
    }
    .await;

    let samples = match benchmark {
        Ok(samples) => {
            db.query(UNSUBSCRIBE_SQL, &[&sub_id])
                .await
                .map_err(|err| format!("kyber.unsubscribe failed: {err}"))?;
            samples
        }
        Err(err) => {
            if let Err(unsub_err) = db.query(UNSUBSCRIBE_SQL, &[&sub_id]).await {
                eprintln!("kyber.unsubscribe failed after benchmark error: {unsub_err}");
            }
            return Err(err);
        }
    };

    let stdout = io::stdout();
    let mut out = io::BufWriter::new(stdout.lock());
    writeln!(out, "sample,micros").map_err(|err| format!("stdout write failed: {err}"))?;
    for (index, micros) in samples.iter().enumerate() {
        writeln!(out, "{},{}", index + 1, micros)
            .map_err(|err| format!("stdout write failed: {err}"))?;
    }
    out.flush()
        .map_err(|err| format!("stdout flush failed: {err}"))?;
    eprintln!("probe ok: {WARMUPS} warmups, {SAMPLES} samples");
    Ok(())
}

#[tokio::main]
async fn main() {
    if let Err(err) = run().await {
        eprintln!("probe failed: {err}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn whole_result_snapshot_is_observed() {
        let mut state = RowState::default();
        let (continues, observed) = process_sub_body(
            &mut state,
            r#"{"cols":[["id",23],["value",20]],"rows":[["1","0"]],"n":1}"#,
            0,
        )
        .unwrap();
        assert!(!continues);
        assert!(observed);
        assert!(state.contains("1", 0));
        assert!(!state.contains("1", 1));
    }

    #[test]
    fn sequential_edits_validate_expected_value() {
        let mut state = RowState::default();
        process_sub_body(&mut state, r#"{"rows":[["1","0"]],"n":1}"#, 0).unwrap();
        let (_, observed) = process_sub_body(
            &mut state,
            r#"{"edits":[["r",0],["a",0,["1","7"]]],"n":2}"#,
            7,
        )
        .unwrap();
        assert!(observed);
        assert!(state.contains("1", 7));
        let (_, observed) = process_sub_body(
            &mut state,
            r#"{"edits":[["r",0],["a",0,["1","8"]]],"n":3}"#,
            9,
        )
        .unwrap();
        assert!(!observed);
    }

    #[test]
    fn move_and_bad_index_are_checked() {
        let mut state = RowState::default();
        process_sub_body(&mut state, r#"{"rows":[["1","3"],["2","4"]],"n":1}"#, 3).unwrap();
        let (_, observed) =
            process_sub_body(&mut state, r#"{"edits":[["m",0,1]],"n":2}"#, 3).unwrap();
        assert!(observed);
        assert_eq!(state.rows[0][0].as_deref(), Some("2"));
        assert_eq!(state.rows[1][0].as_deref(), Some("1"));
        assert!(process_sub_body(&mut state, r#"{"edits":[["r",4]],"n":3}"#, 3).is_err());
    }
}
