use std::collections::{BTreeMap, BTreeSet, HashMap};

use serde_json::Value;

use crate::digest::{Digest, digest_rows};
use crate::error::{Error, Result};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Column {
    pub name: String,
    pub type_oid: u32,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Row {
    pub values: Vec<Option<String>>,
}

impl Row {
    pub fn new(values: Vec<Option<String>>) -> Self {
        Self { values }
    }

    pub fn get<'a>(&'a self, columns: &[Column], name: &str) -> Option<&'a Option<String>> {
        let index = columns.iter().position(|column| column.name == name)?;
        self.values.get(index)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Snapshot {
    pub columns: Vec<Column>,
    pub rows: Vec<Row>,
    pub n: i64,
    pub txids: Vec<String>,
    pub key_columns: Vec<String>,
}

impl Snapshot {
    pub fn column(&self, name: &str) -> Option<&Column> {
        self.columns.iter().find(|column| column.name == name)
    }

    pub fn row(&self, index: usize) -> Option<&Row> {
        self.rows.get(index)
    }

    fn key_indices(&self, columns: &[&str]) -> Result<Vec<usize>> {
        if columns.is_empty() {
            return Err(Error::protocol("snapshot has no key columns"));
        }
        let mut indices = Vec::with_capacity(columns.len());
        for name in columns {
            let matches: Vec<usize> = self
                .columns
                .iter()
                .enumerate()
                .filter(|(_, column)| column.name == *name)
                .map(|(index, _)| index)
                .collect();
            match matches.as_slice() {
                [index] => indices.push(*index),
                [] => {
                    return Err(Error::protocol(format!(
                        "snapshot has no column named {name:?}"
                    )));
                }
                _ => {
                    return Err(Error::protocol(format!(
                        "snapshot has duplicate column named {name:?}"
                    )));
                }
            }
        }
        Ok(indices)
    }

    pub fn key_of(&self, row: &Row, columns: &[&str]) -> Result<Vec<Option<String>>> {
        let indices = self.key_indices(columns)?;
        let mut key = Vec::with_capacity(indices.len());
        for index in indices {
            let value = row
                .values
                .get(index)
                .ok_or_else(|| Error::protocol("row has fewer values than columns"))?;
            key.push(value.clone());
        }
        Ok(key)
    }

    /// Rows keyed by the given column names. Missing duplicate column names or duplicate
    /// row keys are reported as errors.
    pub fn keyed_by(&self, columns: &[&str]) -> Result<BTreeMap<Vec<Option<String>>, Row>> {
        let indices = self.key_indices(columns)?;
        let mut keyed = BTreeMap::new();
        for row in &self.rows {
            let mut key = Vec::with_capacity(indices.len());
            for &index in &indices {
                let value = row
                    .values
                    .get(index)
                    .ok_or_else(|| Error::protocol("row has fewer values than columns"))?;
                key.push(value.clone());
            }
            if keyed.insert(key.clone(), row.clone()).is_some() {
                return Err(Error::protocol(format!("duplicate snapshot key: {key:?}")));
            }
        }
        Ok(keyed)
    }

    pub fn keyed_by_column(&self, column: &str) -> Result<BTreeMap<Option<String>, Row>> {
        let keyed = self.keyed_by(&[column])?;
        Ok(keyed
            .into_iter()
            .map(|(mut key, row)| (key.pop().flatten(), row))
            .collect())
    }

    /// Rows keyed by the subscription's configured key columns.
    pub fn keyed(&self) -> Result<BTreeMap<Vec<Option<String>>, Row>> {
        let columns: Vec<&str> = self.key_columns.iter().map(String::as_str).collect();
        self.keyed_by(&columns)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Edit {
    Remove { index: usize },
    Add { index: usize, row: Row },
    Move { from: usize, to: usize },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Delivery {
    pub snapshot: Snapshot,
    pub edits: Vec<Edit>,
    pub txids: Vec<String>,
    pub resynced: bool,
}

#[derive(Clone, Debug, Default)]
pub struct SubscriptionOptions {
    pub key_columns: Vec<String>,
    pub settings: Vec<(String, String)>,
    pub as_role: Option<String>,
}

impl SubscriptionOptions {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn key_columns<I, S>(mut self, columns: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.key_columns = columns.into_iter().map(Into::into).collect();
        self
    }

    pub fn setting(mut self, key: impl Into<String>, value: impl Into<String>) -> Self {
        self.settings.push((key.into(), value.into()));
        self
    }

    pub fn as_role(mut self, role: impl Into<String>) -> Self {
        self.as_role = Some(role.into());
        self
    }
}

#[derive(Clone, Debug)]
pub(crate) struct SubSpec {
    pub query: String,
    pub params: Vec<Option<String>>,
    pub settings: Vec<(String, String)>,
    pub as_role: Option<String>,
    pub key_columns: Vec<String>,
}

#[derive(Clone, Debug)]
pub(crate) struct WireRow {
    pub seq: i64,
    pub sub: i64,
    pub body: String,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct SubReply {
    pub id: i64,
    pub epoch: i64,
    pub lease: i64,
}

pub(crate) enum Outcome {
    Initial { handle: u64, snapshot: Snapshot },
    Delivery { handle: u64, delivery: Delivery },
    Error { handle: u64, error: Error },
}

pub(crate) enum Effect {
    Subscribe { handle: u64 },
    Unsubscribe { wire_id: i64 },
}

#[derive(Default)]
pub(crate) struct EngineOutput {
    pub effects: Vec<Effect>,
    pub outcomes: Vec<Outcome>,
}

impl EngineOutput {
    fn extend(&mut self, mut other: Self) {
        self.effects.append(&mut other.effects);
        self.outcomes.append(&mut other.outcomes);
    }
}

struct SnapshotState {
    columns: Vec<Column>,
    rows: Vec<Row>,
    digest: Digest,
    n: i64,
    txids: Vec<String>,
}

struct SubEntry {
    spec: SubSpec,
    wire_id: Option<i64>,
    subscribing: bool,
    delivered_once: bool,
    whole_mismatches: u32,
    snapshot: Option<SnapshotState>,
}

impl SubEntry {
    fn make_snapshot(&self, state: &SnapshotState, txids: Vec<String>) -> Snapshot {
        Snapshot {
            columns: state.columns.clone(),
            rows: state.rows.clone(),
            n: state.n,
            txids,
            key_columns: self.spec.key_columns.clone(),
        }
    }
}

pub(crate) struct Engine {
    pub epoch: i64,
    pub told: i64,
    pub after: i64,
    subs: BTreeMap<u64, SubEntry>,
    wire_to_handle: HashMap<i64, u64>,
    buffered: HashMap<i64, Vec<String>>,
}

const MAX_BUFFERED_BODIES: usize = 4096;

impl Engine {
    pub fn new() -> Self {
        Self {
            epoch: 0,
            told: 0,
            after: 0,
            subs: BTreeMap::new(),
            wire_to_handle: HashMap::new(),
            buffered: HashMap::new(),
        }
    }

    pub fn spec(&self, handle: u64) -> Option<&SubSpec> {
        self.subs.get(&handle).map(|sub| &sub.spec)
    }

    pub fn add_subscription(&mut self, handle: u64, spec: SubSpec) -> EngineOutput {
        self.subs.insert(
            handle,
            SubEntry {
                spec,
                wire_id: None,
                subscribing: true,
                delivered_once: false,
                whole_mismatches: 0,
                snapshot: None,
            },
        );
        EngineOutput {
            effects: vec![Effect::Subscribe { handle }],
            outcomes: Vec::new(),
        }
    }

    pub fn remove_subscription(&mut self, handle: u64) -> EngineOutput {
        let mut out = EngineOutput::default();
        if let Some(sub) = self.subs.remove(&handle)
            && let Some(wire_id) = sub.wire_id
        {
            self.wire_to_handle.remove(&wire_id);
            self.buffered.remove(&wire_id);
            out.effects.push(Effect::Unsubscribe { wire_id });
        }
        out
    }

    pub fn fail_all(&mut self, message: &str) -> EngineOutput {
        let mut out = EngineOutput::default();
        for (handle, _) in std::mem::take(&mut self.subs) {
            out.outcomes.push(Outcome::Error {
                handle,
                error: Error::protocol(message),
            });
        }
        self.wire_to_handle.clear();
        self.buffered.clear();
        out
    }

    pub fn on_subscribe_failed(&mut self, handle: u64, error: Error) -> EngineOutput {
        let mut out = EngineOutput::default();
        self.terminate(handle, error, &mut out);
        out
    }

    pub fn on_subscribed(&mut self, handle: u64, reply: SubReply) -> EngineOutput {
        let mut out = EngineOutput::default();
        if !self.subs.contains_key(&handle) {
            out.effects.push(Effect::Unsubscribe { wire_id: reply.id });
            return out;
        }

        if self.epoch == 0 {
            self.epoch = reply.epoch;
            self.told = 0;
            self.after = 0;
        } else if reply.epoch < self.epoch {
            out.effects.push(Effect::Unsubscribe { wire_id: reply.id });
            if let Some(sub) = self.subs.get_mut(&handle) {
                sub.snapshot = None;
                sub.subscribing = true;
            }
            out.effects.push(Effect::Subscribe { handle });
            return out;
        } else if reply.epoch > self.epoch {
            let preserved = self.buffered.remove(&reply.id);
            self.adopt_new_epoch(reply.epoch, &mut out);
            if let Some(bodies) = preserved {
                self.buffered.insert(reply.id, bodies);
            }
        }

        if reply.lease < self.told {
            out.effects.push(Effect::Unsubscribe { wire_id: reply.id });
            if let Some(sub) = self.subs.get_mut(&handle) {
                sub.snapshot = None;
                sub.subscribing = true;
            }
            out.effects.push(Effect::Subscribe { handle });
            return out;
        }
        if reply.lease > self.told {
            self.told = reply.lease;
            self.reset_registered_for_resubscribe(&mut out);
        }

        if let Some(sub) = self.subs.get_mut(&handle) {
            if let Some(old_id) = sub.wire_id.take() {
                self.wire_to_handle.remove(&old_id);
                self.buffered.remove(&old_id);
                out.effects.push(Effect::Unsubscribe { wire_id: old_id });
            }
            sub.wire_id = Some(reply.id);
            sub.subscribing = false;
            sub.snapshot = None;
        }
        self.wire_to_handle.insert(reply.id, handle);

        if let Some(bodies) = self.buffered.remove(&reply.id) {
            for body in bodies {
                if self.subs.get(&handle).and_then(|sub| sub.wire_id) != Some(reply.id) {
                    break;
                }
                let body_out = self.process_sub_body(handle, &body);
                out.extend(body_out);
            }
        }
        out
    }

    pub fn process_rows(&mut self, epoch_sent: i64, rows: &[WireRow]) -> EngineOutput {
        let mut out = EngineOutput::default();
        if epoch_sent != self.epoch {
            return out;
        }
        for row in rows {
            if self.epoch != epoch_sent {
                break;
            }
            if row.sub == 0 {
                let notice_out = self.process_notice(&row.body);
                out.extend(notice_out);
                continue;
            }
            if row.seq <= self.after {
                continue;
            }
            self.after = row.seq;
            match row.sub {
                -1 => {}
                -2 => {
                    let alias_out = self.process_alias(&row.body);
                    out.extend(alias_out);
                }
                sub if sub > 0 => {
                    if let Some(&handle) = self.wire_to_handle.get(&sub) {
                        let body_out = self.process_sub_body(handle, &row.body);
                        out.extend(body_out);
                    } else if self.subs.values().any(|entry| entry.subscribing) {
                        let buffered_len: usize =
                            self.buffered.values().map(Vec::len).sum::<usize>();
                        if buffered_len < MAX_BUFFERED_BODIES {
                            self.buffered.entry(sub).or_default().push(row.body.clone());
                        }
                    }
                }
                _ => {}
            }
        }
        out
    }

    fn process_notice(&mut self, body: &str) -> EngineOutput {
        let mut out = EngineOutput::default();
        let Ok(value) = serde_json::from_str::<Value>(body) else {
            return out;
        };
        if let Some(failed) = value.get("failed").and_then(Value::as_str) {
            let message = format!("kyber's worker could not start: {failed}");
            return self.fail_all(&message);
        }
        if value.get("expired").and_then(Value::as_bool) == Some(true) {
            let told = value.get("told").and_then(Value::as_i64);
            let epoch = value.get("epoch").and_then(Value::as_i64);
            if epoch == Some(self.epoch)
                && let Some(told) = told
            {
                self.expire_lease(told, &mut out);
            }
            return out;
        }
        if value.get("waiting").is_some() || value.get("ahead").is_some() {
            return out;
        }
        if let Some(epoch) = value.get("epoch").and_then(Value::as_i64)
            && epoch != self.epoch
        {
            self.adopt_new_epoch(epoch, &mut out);
        }
        out
    }

    fn expire_lease(&mut self, told: i64, out: &mut EngineOutput) {
        if told <= self.told {
            return;
        }
        self.told = told;
        self.reset_registered_for_resubscribe(out);
    }

    fn reset_registered_for_resubscribe(&mut self, out: &mut EngineOutput) {
        let handles: Vec<u64> = self
            .subs
            .iter()
            .filter(|(_, sub)| sub.wire_id.is_some())
            .map(|(&handle, _)| handle)
            .collect();
        for handle in handles {
            self.reset_sub(handle, out);
        }
    }

    fn reset_sub(&mut self, handle: u64, out: &mut EngineOutput) {
        let Some(sub) = self.subs.get_mut(&handle) else {
            return;
        };
        let old_id = sub.wire_id.take();
        sub.snapshot = None;
        sub.subscribing = true;
        if let Some(old_id) = old_id {
            self.wire_to_handle.remove(&old_id);
            self.buffered.remove(&old_id);
            out.effects.push(Effect::Unsubscribe { wire_id: old_id });
        }
        out.effects.push(Effect::Subscribe { handle });
    }

    fn adopt_new_epoch(&mut self, epoch: i64, out: &mut EngineOutput) {
        if epoch == self.epoch {
            return;
        }
        let registered: Vec<u64> = self
            .subs
            .iter()
            .filter(|(_, sub)| sub.wire_id.is_some())
            .map(|(&handle, _)| handle)
            .collect();
        let mut old_ids = Vec::new();
        for &handle in &registered {
            if let Some(sub) = self.subs.get_mut(&handle) {
                if let Some(wire_id) = sub.wire_id.take() {
                    old_ids.push(wire_id);
                }
                sub.snapshot = None;
                sub.subscribing = true;
            }
        }
        for sub in self.subs.values_mut() {
            sub.snapshot = None;
        }
        self.epoch = epoch;
        self.told = 0;
        self.after = 0;
        self.wire_to_handle.clear();
        self.buffered.clear();
        for wire_id in old_ids {
            out.effects.push(Effect::Unsubscribe { wire_id });
        }
        for handle in registered {
            out.effects.push(Effect::Subscribe { handle });
        }
    }

    fn process_alias(&mut self, body: &str) -> EngineOutput {
        let mut out = EngineOutput::default();
        let Ok(value) = serde_json::from_str::<Value>(body) else {
            return out;
        };
        let Some(same) = value.get("same").and_then(Value::as_str) else {
            return out;
        };
        let mut handles = BTreeSet::new();
        for token in same.split_whitespace() {
            if let Some((sub_id, _)) = token.split_once(':')
                && let Ok(sub_id) = sub_id.parse::<i64>()
                && let Some(&handle) = self.wire_to_handle.get(&sub_id)
            {
                handles.insert(handle);
            }
        }
        for handle in handles {
            self.reset_sub(handle, &mut out);
        }
        out
    }

    fn process_sub_body(&mut self, handle: u64, body: &str) -> EngineOutput {
        let mut out = EngineOutput::default();
        if !self.subs.contains_key(&handle) {
            return out;
        }
        let Ok(value) = serde_json::from_str::<Value>(body) else {
            self.terminate(
                handle,
                Error::protocol(format!("invalid subscription body JSON: {body:?}")),
                &mut out,
            );
            return out;
        };
        if let Some(error) = value.get("error") {
            let message = error
                .as_str()
                .map(str::to_string)
                .unwrap_or_else(|| error.to_string());
            let code = value
                .get("code")
                .and_then(Value::as_str)
                .map(str::to_string);
            self.terminate(handle, Error::with_code(message, code), &mut out);
            return out;
        }
        if value.get("warning").is_some() {
            return out;
        }
        if value.get("rows").is_some() || value.get("cols").is_some() {
            self.process_whole(handle, &value, &mut out);
        } else if let Some(edits) = value.get("edits") {
            self.process_edits(handle, &value, edits, &mut out);
        } else {
            self.terminate(
                handle,
                Error::protocol("subscription body has neither rows nor edits"),
                &mut out,
            );
        }
        out
    }

    fn process_whole(&mut self, handle: u64, value: &Value, out: &mut EngineOutput) {
        let parsed = parse_columns(value).and_then(|columns| {
            let rows = parse_rows_field(value)?;
            let n = value
                .get("n")
                .and_then(Value::as_i64)
                .ok_or_else(|| Error::protocol("result body missing n"))?;
            let digest = value
                .get("digest")
                .and_then(Value::as_str)
                .ok_or_else(|| Error::protocol("result body missing digest"))?
                .to_string();
            let txids = parse_txids(value)?;
            Ok((columns, rows, n, digest, txids))
        });
        let (columns, rows, n, digest, txids) = match parsed {
            Ok(parsed) => parsed,
            Err(error) => {
                self.terminate(handle, error, out);
                return;
            }
        };
        let row_values: Vec<Vec<Option<String>>> =
            rows.iter().map(|row| row.values.clone()).collect();
        let actual = digest_rows(&row_values);
        if actual != digest {
            let failures = match self.subs.get_mut(&handle) {
                Some(sub) => {
                    sub.whole_mismatches = sub.whole_mismatches.saturating_add(1);
                    sub.whole_mismatches
                }
                None => return,
            };
            if failures >= 3 {
                self.terminate(
                    handle,
                    Error::protocol(format!(
                        "live result digest mismatch persisted for 3 whole results (expected {digest}, got {actual})"
                    )),
                    out,
                );
            } else {
                self.reset_sub(handle, out);
            }
            return;
        }

        let mut digest_state = Digest::new();
        for row in &rows {
            digest_state.toggle(&row.values);
        }
        let state = SnapshotState {
            columns,
            rows,
            digest: digest_state,
            n,
            txids: txids.clone(),
        };
        let Some(sub) = self.subs.get_mut(&handle) else {
            return;
        };
        sub.whole_mismatches = 0;
        let initial = !sub.delivered_once;
        sub.delivered_once = true;
        let snapshot = sub.make_snapshot(&state, txids.clone());
        sub.snapshot = Some(state);
        if initial {
            out.outcomes.push(Outcome::Initial { handle, snapshot });
        } else {
            out.outcomes.push(Outcome::Delivery {
                handle,
                delivery: Delivery {
                    snapshot,
                    edits: Vec::new(),
                    txids,
                    resynced: true,
                },
            });
        }
    }

    fn process_edits(
        &mut self,
        handle: u64,
        value: &Value,
        edits_value: &Value,
        out: &mut EngineOutput,
    ) {
        let parsed_meta = (|| -> Result<(i64, String, Vec<String>, &Vec<Value>)> {
            let n = value
                .get("n")
                .and_then(Value::as_i64)
                .ok_or_else(|| Error::protocol("edit body missing n"))?;
            let digest = value
                .get("digest")
                .and_then(Value::as_str)
                .ok_or_else(|| Error::protocol("edit body missing digest"))?
                .to_string();
            let txids = parse_txids(value)?;
            let edits = edits_value
                .as_array()
                .ok_or_else(|| Error::protocol("edits is not an array"))?;
            Ok((n, digest, txids, edits))
        })();
        let (n, digest, txids, edits) = match parsed_meta {
            Ok(parsed) => parsed,
            Err(error) => {
                self.terminate(handle, error, out);
                return;
            }
        };

        let prepared = {
            let Some(sub) = self.subs.get_mut(&handle) else {
                return;
            };
            let key_columns = sub.spec.key_columns.clone();
            match sub.snapshot.as_mut() {
                None => Err(()),
                Some(state) => {
                    if n != state.n.saturating_add(1) {
                        Err(())
                    } else {
                        let mut parsed_edits = Vec::with_capacity(edits.len());
                        let mut needs_repair = false;
                        for edit in edits {
                            match parse_edit(edit, &mut state.rows, &mut state.digest) {
                                Ok(parsed) => parsed_edits.push(parsed),
                                Err(_) => {
                                    needs_repair = true;
                                    break;
                                }
                            }
                        }
                        if !needs_repair {
                            let expected = state.digest.ends(
                                state.rows.len(),
                                state.rows.first().map(|row| row.values.as_slice()),
                                state.rows.last().map(|row| row.values.as_slice()),
                            );
                            if expected != digest {
                                needs_repair = true;
                            }
                        }
                        if needs_repair {
                            Err(())
                        } else {
                            state.n = n;
                            state.txids = txids.clone();
                            Ok((
                                Snapshot {
                                    columns: state.columns.clone(),
                                    rows: state.rows.clone(),
                                    n: state.n,
                                    txids: txids.clone(),
                                    key_columns,
                                },
                                parsed_edits,
                            ))
                        }
                    }
                }
            }
        };
        match prepared {
            Ok((snapshot, parsed_edits)) => {
                out.outcomes.push(Outcome::Delivery {
                    handle,
                    delivery: Delivery {
                        snapshot,
                        edits: parsed_edits,
                        txids,
                        resynced: false,
                    },
                });
            }
            Err(()) => self.reset_sub(handle, out),
        }
    }

    fn terminate(&mut self, handle: u64, error: Error, out: &mut EngineOutput) {
        if let Some(sub) = self.subs.remove(&handle)
            && let Some(wire_id) = sub.wire_id
        {
            self.wire_to_handle.remove(&wire_id);
            self.buffered.remove(&wire_id);
            out.effects.push(Effect::Unsubscribe { wire_id });
        }
        out.outcomes.push(Outcome::Error { handle, error });
    }
}

fn parse_columns(value: &Value) -> Result<Vec<Column>> {
    let cols = value
        .get("cols")
        .and_then(Value::as_array)
        .ok_or_else(|| Error::protocol("whole result missing cols array"))?;
    let mut columns = Vec::with_capacity(cols.len());
    for col in cols {
        let pair = col
            .as_array()
            .filter(|pair| pair.len() == 2)
            .ok_or_else(|| Error::protocol("column description is not a two-element array"))?;
        let name = pair[0]
            .as_str()
            .ok_or_else(|| Error::protocol("column name is not a string"))?
            .to_string();
        let oid = pair[1]
            .as_u64()
            .and_then(|oid| u32::try_from(oid).ok())
            .ok_or_else(|| Error::protocol("column type OID is not a 32-bit integer"))?;
        columns.push(Column {
            name,
            type_oid: oid,
        });
    }
    Ok(columns)
}

fn parse_row(value: &Value) -> Result<Row> {
    let cells = value
        .as_array()
        .ok_or_else(|| Error::protocol("row is not an array"))?;
    let mut values = Vec::with_capacity(cells.len());
    for cell in cells {
        let parsed = match cell {
            Value::Null => None,
            Value::String(text) => Some(text.clone()),
            _ => return Err(Error::protocol("row value is not a string or null")),
        };
        values.push(parsed);
    }
    Ok(Row { values })
}

fn parse_rows_field(value: &Value) -> Result<Vec<Row>> {
    let rows = value
        .get("rows")
        .and_then(Value::as_array)
        .ok_or_else(|| Error::protocol("whole result missing rows array"))?;
    rows.iter().map(parse_row).collect()
}

fn parse_txids(value: &Value) -> Result<Vec<String>> {
    let Some(txids) = value.get("txids") else {
        return Ok(Vec::new());
    };
    let Some(array) = txids.as_array() else {
        return Err(Error::protocol("txids is not an array"));
    };
    let mut parsed = Vec::with_capacity(array.len());
    for txid in array {
        match txid {
            Value::String(text) => parsed.push(text.clone()),
            Value::Number(number) if number.is_i64() || number.is_u64() => {
                parsed.push(number.to_string());
            }
            _ => return Err(Error::protocol("txid is not a string")),
        }
    }
    Ok(parsed)
}

fn parse_index(value: &Value) -> Result<usize> {
    value
        .as_u64()
        .and_then(|index| usize::try_from(index).ok())
        .ok_or_else(|| Error::protocol("edit index is not a non-negative integer"))
}

fn parse_edit(edit: &Value, rows: &mut Vec<Row>, digest: &mut Digest) -> Result<Edit> {
    let parts = edit
        .as_array()
        .ok_or_else(|| Error::protocol("edit is not an array"))?;
    let kind = parts
        .first()
        .and_then(Value::as_str)
        .ok_or_else(|| Error::protocol("edit missing kind"))?;
    match kind {
        "r" => {
            let index = parse_index(
                parts
                    .get(1)
                    .ok_or_else(|| Error::protocol("remove edit missing index"))?,
            )?;
            if index >= rows.len() {
                return Err(Error::protocol(format!(
                    "remove index {index} out of range"
                )));
            }
            let removed = rows.remove(index);
            digest.toggle(&removed.values);
            Ok(Edit::Remove { index })
        }
        "a" => {
            let index = parse_index(
                parts
                    .get(1)
                    .ok_or_else(|| Error::protocol("add edit missing index"))?,
            )?;
            if index > rows.len() {
                return Err(Error::protocol(format!("add index {index} out of range")));
            }
            let row = parse_row(
                parts
                    .get(2)
                    .ok_or_else(|| Error::protocol("add edit missing row"))?,
            )?;
            digest.toggle(&row.values);
            rows.insert(index, row.clone());
            Ok(Edit::Add { index, row })
        }
        "m" => {
            let from = parse_index(
                parts
                    .get(1)
                    .ok_or_else(|| Error::protocol("move edit missing from index"))?,
            )?;
            let to = parse_index(
                parts
                    .get(2)
                    .ok_or_else(|| Error::protocol("move edit missing to index"))?,
            )?;
            if from >= rows.len() {
                return Err(Error::protocol(format!(
                    "move from index {from} out of range"
                )));
            }
            let row = rows.remove(from);
            if to > rows.len() {
                rows.insert(from, row);
                return Err(Error::protocol(format!("move to index {to} out of range")));
            }
            rows.insert(to, row);
            Ok(Edit::Move { from, to })
        }
        other => Err(Error::protocol(format!("unknown edit kind: {other}"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec() -> SubSpec {
        SubSpec {
            query: "select id, value from t order by id".to_string(),
            params: Vec::new(),
            settings: Vec::new(),
            as_role: None,
            key_columns: vec!["id".to_string()],
        }
    }

    fn row(values: &[&str]) -> Row {
        Row {
            values: values.iter().map(|v| Some((*v).to_string())).collect(),
        }
    }

    fn whole_json(rows: &[Vec<Option<String>>], n: i64) -> String {
        let rows_json: Vec<Value> = rows
            .iter()
            .map(|row| {
                Value::Array(
                    row.iter()
                        .map(|v| v.as_ref().map_or(Value::Null, |s| Value::String(s.clone())))
                        .collect(),
                )
            })
            .collect();
        serde_json::json!({
            "cols": [["id", 23], ["value", 20]],
            "rows": rows_json,
            "txids": [],
            "n": n,
            "digest": digest_rows(rows),
        })
        .to_string()
    }

    fn edits_json(before: &[Vec<Option<String>>], edits: Value, n: i64) -> String {
        let rows: Vec<Row> = before
            .iter()
            .map(|values| Row {
                values: values.clone(),
            })
            .collect();
        let mut rows = rows;
        let mut digest = Digest::of(before);
        let parsed = edits.as_array().unwrap();
        for edit in parsed {
            parse_edit(edit, &mut rows, &mut digest).unwrap();
        }
        let after: Vec<Vec<Option<String>>> = rows.iter().map(|row| row.values.clone()).collect();
        let expected = digest.ends(
            after.len(),
            after.first().map(Vec::as_slice),
            after.last().map(Vec::as_slice),
        );
        serde_json::json!({
            "edits": edits,
            "txids": ["1"],
            "n": n,
            "digest": expected,
        })
        .to_string()
    }

    fn wire(seq: i64, sub: i64, body: impl Into<String>) -> WireRow {
        WireRow {
            seq,
            sub,
            body: body.into(),
        }
    }

    fn initial_engine() -> (Engine, EngineOutput) {
        let mut engine = Engine::new();
        let out = engine.add_subscription(1, spec());
        assert!(matches!(
            out.effects.as_slice(),
            [Effect::Subscribe { handle: 1 }]
        ));
        let out = engine.on_subscribed(
            1,
            SubReply {
                id: 10,
                epoch: 7,
                lease: 1,
            },
        );
        assert!(out.outcomes.is_empty());
        (engine, out)
    }

    fn expect_initial(engine: &mut Engine, body: String) -> Snapshot {
        let out = engine.process_rows(7, &[wire(1, 10, body)]);
        assert_eq!(out.outcomes.len(), 1);
        match out.outcomes.into_iter().next().unwrap() {
            Outcome::Initial { handle, snapshot } => {
                assert_eq!(handle, 1);
                snapshot
            }
            _ => panic!("expected initial outcome"),
        }
    }

    #[test]
    fn whole_snapshot_is_keyed_and_acknowledged() {
        let (mut engine, _) = initial_engine();
        let rows = vec![
            vec![Some("1".to_string()), Some("0".to_string())],
            vec![Some("2".to_string()), Some("2".to_string())],
        ];
        let snapshot = expect_initial(&mut engine, whole_json(&rows, 1));
        assert_eq!(snapshot.rows.len(), 2);
        assert_eq!(snapshot.n, 1);
        assert_eq!(engine.after, 1);
        let keyed = snapshot.keyed().unwrap();
        assert_eq!(
            keyed
                .get(&vec![Some("2".to_string())])
                .unwrap()
                .get(&snapshot.columns, "value"),
            Some(&Some("2".to_string()))
        );
        assert_eq!(
            snapshot
                .keyed_by_column("id")
                .unwrap()
                .get(&Some("1".to_string()))
                .unwrap()
                .get(&snapshot.columns, "value"),
            Some(&Some("0".to_string()))
        );

        // Duplicate sequence is ignored, and reset notices with seq 0 still apply.
        let duplicate = engine.process_rows(7, &[wire(1, 10, whole_json(&rows, 1))]);
        assert!(duplicate.outcomes.is_empty());
        let notice = engine.process_rows(7, &[wire(0, 0, r#"{"waiting":{"seconds":1}}"#)]);
        assert!(notice.outcomes.is_empty());
        assert!(notice.effects.is_empty());
    }

    #[test]
    fn ordered_edits_match_digest_and_snapshot() {
        let (mut engine, _) = initial_engine();
        let rows = vec![
            vec![Some("1".to_string()), Some("0".to_string())],
            vec![Some("2".to_string()), Some("2".to_string())],
        ];
        let snapshot = expect_initial(&mut engine, whole_json(&rows, 1));
        assert_eq!(snapshot.rows[0], row(&["1", "0"]));
        let edits = serde_json::json!([["r", 0], ["a", 0, ["1", "1"]], ["m", 1, 0]]);
        let body = edits_json(&rows, edits, 2);
        let out = engine.process_rows(7, &[wire(2, 10, body)]);
        assert_eq!(out.outcomes.len(), 1);
        match out.outcomes.into_iter().next().unwrap() {
            Outcome::Delivery { handle, delivery } => {
                assert_eq!(handle, 1);
                assert!(!delivery.resynced);
                assert_eq!(
                    delivery.edits,
                    vec![
                        Edit::Remove { index: 0 },
                        Edit::Add {
                            index: 0,
                            row: row(&["1", "1"]),
                        },
                        Edit::Move { from: 1, to: 0 },
                    ]
                );
                assert_eq!(delivery.snapshot.rows[0], row(&["2", "2"]));
                assert_eq!(delivery.snapshot.rows[1], row(&["1", "1"]));
                assert_eq!(delivery.snapshot.n, 2);
                assert_eq!(delivery.txids, vec!["1".to_string()]);
            }
            _ => panic!("expected delivery"),
        }
        assert_eq!(engine.after, 2);
    }

    #[test]
    fn edit_gap_and_bad_digest_resubscribe_without_mixing() {
        let (mut engine, _) = initial_engine();
        let old_rows = vec![vec![Some("1".to_string()), Some("0".to_string())]];
        let _ = expect_initial(&mut engine, whole_json(&old_rows, 1));

        let edits = serde_json::json!([["a", 1, ["2", "9"]]]);
        let gap = edits_json(&old_rows, edits, 3); // expected n=2
        let out = engine.process_rows(7, &[wire(2, 10, gap)]);
        assert!(out.outcomes.is_empty());
        assert!(matches!(
            out.effects.as_slice(),
            [
                Effect::Unsubscribe { wire_id: 10 },
                Effect::Subscribe { handle: 1 }
            ]
        ));
        assert_eq!(engine.after, 2);

        // Old wire id is gone; a late body must not touch the cleared snapshot.
        let stale = engine.process_rows(7, &[wire(3, 10, whole_json(&old_rows, 1))]);
        assert!(stale.outcomes.is_empty());
        assert!(
            engine
                .process_rows(
                    7,
                    &[wire(4, 10, edits_json(&old_rows, serde_json::json!([]), 2))]
                )
                .outcomes
                .is_empty()
        );

        // Resubscribe with the same lease; the whole result is a resync with only new state.
        let _ = engine.on_subscribed(
            1,
            SubReply {
                id: 11,
                epoch: 7,
                lease: 1,
            },
        );
        let new_rows = vec![
            vec![Some("2".to_string()), Some("9".to_string())],
            vec![Some("3".to_string()), Some("3".to_string())],
        ];
        let out = engine.process_rows(7, &[wire(5, 11, whole_json(&new_rows, 1))]);
        match out.outcomes.into_iter().next().unwrap() {
            Outcome::Delivery { delivery, .. } => {
                assert!(delivery.resynced);
                assert_eq!(
                    delivery.snapshot.rows,
                    vec![row(&["2", "9"]), row(&["3", "3"])]
                );
            }
            _ => panic!("expected resynced delivery"),
        }
    }

    #[test]
    fn edit_digest_mismatch_repairs() {
        let (mut engine, _) = initial_engine();
        let rows = vec![vec![Some("1".to_string()), Some("0".to_string())]];
        let _ = expect_initial(&mut engine, whole_json(&rows, 1));
        let body = serde_json::json!({
            "edits": [["a", 1, ["2", "1"]]],
            "txids": [],
            "n": 2,
            "digest": "2:0000000000000000:0000000000000000:0000000000000000",
        })
        .to_string();
        let out = engine.process_rows(7, &[wire(2, 10, body)]);
        assert!(out.outcomes.is_empty());
        assert!(matches!(
            out.effects.as_slice(),
            [
                Effect::Unsubscribe { wire_id: 10 },
                Effect::Subscribe { handle: 1 }
            ]
        ));
    }

    #[test]
    fn three_whole_digest_failures_terminate_after_two_repairs() {
        let (mut engine, _) = initial_engine();
        let bad = serde_json::json!({
            "cols": [["id", 23], ["value", 20]],
            "rows": [["1", "0"]],
            "txids": [],
            "n": 1,
            "digest": "1:0000000000000000:0000000000000000:0000000000000000",
        })
        .to_string();
        for attempt in 1..=3 {
            let id = 10 + i64::from(attempt - 1);
            if attempt > 1 {
                let _ = engine.on_subscribed(
                    1,
                    SubReply {
                        id,
                        epoch: 7,
                        lease: 1,
                    },
                );
            }
            let out = engine.process_rows(7, &[wire(i64::from(attempt), id, bad.clone())]);
            if attempt < 3 {
                assert!(out.outcomes.is_empty());
                assert!(matches!(
                    out.effects.as_slice(),
                    [Effect::Unsubscribe { .. }, Effect::Subscribe { handle: 1 }]
                ));
            } else {
                assert!(matches!(
                    out.outcomes.as_slice(),
                    [Outcome::Error { handle: 1, .. }]
                ));
            }
        }
    }

    #[test]
    fn epoch_notice_resets_and_resubscribes() {
        let (mut engine, _) = initial_engine();
        let rows = vec![vec![Some("1".to_string()), Some("0".to_string())]];
        let _ = expect_initial(&mut engine, whole_json(&rows, 1));

        // Notices are processed even with seq 0 while after is already 2.
        let notice = engine.process_rows(7, &[wire(0, 0, r#"{"epoch":8}"#)]);
        assert_eq!(engine.epoch, 8);
        assert_eq!(engine.told, 0);
        assert_eq!(engine.after, 0);
        assert!(notice.outcomes.is_empty());
        assert!(matches!(
            notice.effects.as_slice(),
            [
                Effect::Unsubscribe { wire_id: 10 },
                Effect::Subscribe { handle: 1 }
            ]
        ));

        // Old epoch rows are ignored, and old state cannot leak into a resynced result.
        let stale = engine.process_rows(7, &[wire(1, 10, whole_json(&rows, 1))]);
        assert!(stale.outcomes.is_empty());
        let _ = engine.on_subscribed(
            1,
            SubReply {
                id: 20,
                epoch: 8,
                lease: 1,
            },
        );
        let new_rows = vec![vec![Some("7".to_string()), Some("7".to_string())]];
        let out = engine.process_rows(8, &[wire(2, 20, whole_json(&new_rows, 1))]);
        match out.outcomes.into_iter().next().unwrap() {
            Outcome::Delivery { delivery, .. } => {
                assert!(delivery.resynced);
                assert_eq!(delivery.snapshot.rows, vec![row(&["7", "7"])]);
            }
            _ => panic!("expected resynced delivery"),
        }
    }

    #[test]
    fn lease_loss_resubscribes_without_clearing_ack() {
        let (mut engine, _) = initial_engine();
        let rows = vec![vec![Some("1".to_string()), Some("0".to_string())]];
        let _ = expect_initial(&mut engine, whole_json(&rows, 1));
        // Consume a second body so after is 2 and engine holds two rows.
        let edits = serde_json::json!([["a", 1, ["2", "2"]]]);
        let _ = engine.process_rows(7, &[wire(2, 10, edits_json(&rows, edits, 2))]);

        let notice =
            engine.process_rows(7, &[wire(0, 0, r#"{"expired":true,"told":2,"epoch":7}"#)]);
        assert_eq!(engine.told, 2);
        assert_eq!(engine.after, 2, "lease loss keeps the last applied seq");
        assert!(matches!(
            notice.effects.as_slice(),
            [
                Effect::Unsubscribe { wire_id: 10 },
                Effect::Subscribe { handle: 1 }
            ]
        ));

        // A subscribe reply that joined the old lease is dropped and retried.
        let retry = engine.on_subscribed(
            1,
            SubReply {
                id: 21,
                epoch: 7,
                lease: 1,
            },
        );
        assert!(retry.outcomes.is_empty());
        assert!(matches!(
            retry.effects.as_slice(),
            [
                Effect::Unsubscribe { wire_id: 21 },
                Effect::Subscribe { handle: 1 }
            ]
        ));
        assert!(engine.wire_to_handle.is_empty());

        let _ = engine.on_subscribed(
            1,
            SubReply {
                id: 22,
                epoch: 7,
                lease: 2,
            },
        );
        let fresh = vec![vec![Some("9".to_string()), Some("9".to_string())]];
        let out = engine.process_rows(7, &[wire(3, 22, whole_json(&fresh, 1))]);
        match out.outcomes.into_iter().next().unwrap() {
            Outcome::Delivery { delivery, .. } => {
                assert!(delivery.resynced);
                assert_eq!(delivery.snapshot.rows, vec![row(&["9", "9"])]);
            }
            _ => panic!("expected resynced delivery"),
        }
    }

    #[test]
    fn older_epoch_subscribe_reply_is_retried() {
        let mut engine = Engine::new();
        let _ = engine.add_subscription(1, spec());
        let _ = engine.add_subscription(2, spec());
        let _ = engine.on_subscribed(
            2,
            SubReply {
                id: 20,
                epoch: 7,
                lease: 1,
            },
        );
        let retry = engine.on_subscribed(
            1,
            SubReply {
                id: 12,
                epoch: 6,
                lease: 1,
            },
        );
        assert!(matches!(
            retry.effects.as_slice(),
            [
                Effect::Unsubscribe { wire_id: 12 },
                Effect::Subscribe { handle: 1 }
            ]
        ));
        assert!(!engine.wire_to_handle.contains_key(&12));
        assert_eq!(engine.wire_to_handle.get(&20), Some(&2));
    }

    #[test]
    fn error_body_terminates_and_alias_repairs() {
        let (mut engine, _) = initial_engine();
        let rows = vec![vec![Some("1".to_string()), Some("0".to_string())]];
        let _ = expect_initial(&mut engine, whole_json(&rows, 1));
        let alias = engine.process_rows(7, &[wire(2, -2, r#"{"same":"1 10:1"}"#)]);
        assert!(alias.outcomes.is_empty());
        assert!(matches!(
            alias.effects.as_slice(),
            [
                Effect::Unsubscribe { wire_id: 10 },
                Effect::Subscribe { handle: 1 }
            ]
        ));
        let _ = engine.on_subscribed(
            1,
            SubReply {
                id: 13,
                epoch: 7,
                lease: 1,
            },
        );
        let error = engine.process_rows(
            7,
            &[wire(3, 13, r#"{"error":"bad query","code":"0A000","n":1}"#)],
        );
        match error.outcomes.into_iter().next().unwrap() {
            Outcome::Error { handle, error } => {
                assert_eq!(handle, 1);
                assert_eq!(error.message(), "bad query");
                assert_eq!(error.code(), Some("0A000"));
            }
            _ => panic!("expected error outcome"),
        }
    }
}
