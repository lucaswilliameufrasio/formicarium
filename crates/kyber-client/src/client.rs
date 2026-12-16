use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use tokio::sync::mpsc;
use tokio::sync::oneshot;
use tokio::task::AbortHandle;
use tokio::time::sleep;
use tokio_postgres::types::ToSql;
use tokio_postgres::{Client, NoTls, Row as PgRow};

use crate::error::{Error, Result};
use crate::state::{
    Delivery, Effect, Engine, EngineOutput, Outcome, Snapshot, SubReply, SubSpec,
    SubscriptionOptions, WireRow,
};

const SUBSCRIBE_SQL: &str = "select id, epoch, lease from kyber.subscribe($1, $2, $3::text[], $4::text[], case when $5::text is null then null::regrole else quote_ident($5::text)::regrole end)";
const NEXT_SQL: &str = "select seq, sub, body from kyber.next($1, $2, $3, $4)";
const UNSUBSCRIBE_SQL: &str = "select kyber.unsubscribe($1)";
const NEXT_WAIT_MS: i32 = 500;
const UPDATE_QUEUE: usize = 1024;
const SUBSCRIBE_RETRY: Duration = Duration::from_secs(10);

async fn connect_pg(url: &str) -> Result<Client> {
    let (client, connection) = tokio_postgres::connect(url, NoTls)
        .await
        .map_err(Error::from_pg)?;
    tokio::spawn(async move {
        let _ = connection.await;
    });
    Ok(client)
}

struct Control {
    url: String,
    client: Client,
}

impl Control {
    async fn connect(url: &str) -> Result<Self> {
        Ok(Self {
            url: url.to_string(),
            client: connect_pg(url).await?,
        })
    }

    async fn reconnect(&mut self) -> Result<()> {
        self.client = connect_pg(&self.url).await?;
        Ok(())
    }

    async fn query_rows(
        &mut self,
        sql: &str,
        params: &[&(dyn ToSql + Sync)],
    ) -> Result<Vec<PgRow>> {
        for attempt in 0..2 {
            if self.client.is_closed() {
                self.reconnect().await?;
            }
            match self.client.query(sql, params).await {
                Ok(rows) => return Ok(rows),
                Err(error) => {
                    if error.as_db_error().is_none() && attempt == 0 {
                        self.reconnect().await?;
                        continue;
                    }
                    return Err(Error::from_pg(error));
                }
            }
        }
        Err(Error::protocol("control query retry exhausted"))
    }

    async fn load_settings(&mut self) -> Result<Vec<(String, String)>> {
        let timezone = self
            .query_rows("show timezone", &[])
            .await?
            .into_iter()
            .next()
            .ok_or_else(|| Error::protocol("show timezone returned no row"))?
            .try_get::<_, String>(0)
            .map_err(Error::from_pg)?;
        let datestyle = self
            .query_rows("show datestyle", &[])
            .await?
            .into_iter()
            .next()
            .ok_or_else(|| Error::protocol("show datestyle returned no row"))?
            .try_get::<_, String>(0)
            .map_err(Error::from_pg)?;
        Ok(vec![
            ("TimeZone".to_string(), timezone),
            ("DateStyle".to_string(), datestyle),
            ("kyber.deliver_together".to_string(), "off".to_string()),
        ])
    }

    async fn subscribe(
        &mut self,
        channel: i64,
        spec: &SubSpec,
        base_settings: &[(String, String)],
    ) -> Result<SubReply> {
        let mut settings = Vec::with_capacity((base_settings.len() + spec.settings.len()) * 2);
        for (key, value) in base_settings.iter().chain(spec.settings.iter()) {
            settings.push(key.clone());
            settings.push(value.clone());
        }
        let query = spec.query.clone();
        let params = spec.params.clone();
        let role = spec.as_role.as_deref();
        let deadline = tokio::time::Instant::now() + SUBSCRIBE_RETRY;
        loop {
            let values: [&(dyn ToSql + Sync); 5] = [&channel, &query, &params, &settings, &role];
            let result = self.query_rows(SUBSCRIBE_SQL, &values).await;
            match result {
                Ok(rows) => {
                    let row = rows
                        .into_iter()
                        .next()
                        .ok_or_else(|| Error::protocol("kyber.subscribe returned no row"))?;
                    let id = row.try_get::<_, i64>(0).map_err(Error::from_pg)?;
                    let epoch = row.try_get::<_, i64>(1).map_err(Error::from_pg)?;
                    let lease = row.try_get::<_, i64>(2).map_err(Error::from_pg)?;
                    return Ok(SubReply { id, epoch, lease });
                }
                Err(error) if error.code() == Some("53200") => {
                    if tokio::time::Instant::now() >= deadline {
                        return Err(error);
                    }
                    sleep(Duration::from_millis(100)).await;
                }
                Err(error) => return Err(error),
            }
        }
    }

    async fn unsubscribe(&mut self, sub_id: i64) -> Result<()> {
        let values: [&(dyn ToSql + Sync); 1] = [&sub_id];
        self.query_rows(UNSUBSCRIBE_SQL, &values).await?;
        Ok(())
    }
}

struct Shared {
    after: AtomicI64,
    epoch: AtomicI64,
    started: AtomicBool,
    stopped: AtomicBool,
}

enum Command {
    Subscribe {
        handle: u64,
        spec: SubSpec,
        initial: oneshot::Sender<Result<Snapshot>>,
        ready: oneshot::Sender<mpsc::Receiver<Result<Delivery>>>,
    },
    Unsubscribe {
        handle: u64,
        ack: Option<oneshot::Sender<Result<()>>>,
    },
    Shutdown {
        ack: oneshot::Sender<()>,
    },
}

enum Event {
    Rows { epoch: i64, rows: Vec<WireRow> },
    Fatal(String),
}

struct SubSender {
    updates: mpsc::Sender<Result<Delivery>>,
    initial: Option<oneshot::Sender<Result<Snapshot>>>,
}

struct Manager {
    engine: Engine,
    control: Control,
    settings: Vec<(String, String)>,
    channel: i64,
    shared: Arc<Shared>,
    senders: HashMap<u64, SubSender>,
}

impl Manager {
    fn sync_shared(&self) {
        self.shared
            .after
            .store(self.engine.after, Ordering::Relaxed);
        self.shared
            .epoch
            .store(self.engine.epoch, Ordering::Relaxed);
        if self.engine.epoch != 0 {
            self.shared.started.store(true, Ordering::Relaxed);
        }
    }

    async fn run(
        mut self,
        mut commands: mpsc::UnboundedReceiver<Command>,
        mut events: mpsc::UnboundedReceiver<Event>,
    ) {
        loop {
            let next = tokio::select! {
                command = commands.recv() => Next::Command(command),
                event = events.recv() => Next::Event(event),
            };
            match next {
                Next::Command(Some(Command::Shutdown { ack })) => {
                    self.shutdown().await;
                    let _ = ack.send(());
                    break;
                }
                Next::Command(Some(command)) => self.handle_command(command).await,
                Next::Command(None) => break,
                Next::Event(Some(event)) => self.handle_event(event).await,
                Next::Event(None) => {
                    let out = self.engine.fail_all("live reader stopped");
                    self.sync_shared();
                    self.run_output(out).await;
                    break;
                }
            }
        }
    }

    async fn shutdown(&mut self) {
        self.shared.stopped.store(true, Ordering::Relaxed);
        let handles: Vec<u64> = self.senders.keys().copied().collect();
        self.senders.clear();
        let mut effects = Vec::new();
        for handle in handles {
            let out = self.engine.remove_subscription(handle);
            effects.extend(out.effects);
        }
        for effect in effects {
            if let Effect::Unsubscribe { wire_id } = effect {
                let _ = self.control.unsubscribe(wire_id).await;
            }
        }
    }

    async fn handle_command(&mut self, command: Command) {
        match command {
            Command::Subscribe {
                handle,
                spec,
                initial,
                ready,
            } => {
                let (updates, updates_rx) = mpsc::channel(UPDATE_QUEUE);
                self.senders.insert(
                    handle,
                    SubSender {
                        updates,
                        initial: Some(initial),
                    },
                );
                let out = self.engine.add_subscription(handle, spec);
                self.sync_shared();
                let _ = ready.send(updates_rx);
                self.run_output(out).await;
            }
            Command::Unsubscribe { handle, ack } => {
                self.senders.remove(&handle);
                let out = self.engine.remove_subscription(handle);
                self.sync_shared();
                self.run_output(out).await;
                if let Some(ack) = ack {
                    let _ = ack.send(Ok(()));
                }
            }
            Command::Shutdown { .. } => {}
        }
    }

    async fn handle_event(&mut self, event: Event) {
        let out = match event {
            Event::Rows { epoch, rows } => self.engine.process_rows(epoch, &rows),
            Event::Fatal(message) => self.engine.fail_all(&message),
        };
        self.sync_shared();
        self.run_output(out).await;
    }

    async fn run_output(&mut self, output: EngineOutput) {
        let mut effects = VecDeque::from(output.effects);
        let closing = self.deliver_outcomes(output.outcomes);
        effects.extend(closing);
        while let Some(effect) = effects.pop_front() {
            match effect {
                Effect::Unsubscribe { wire_id } => {
                    let _ = self.control.unsubscribe(wire_id).await;
                }
                Effect::Subscribe { handle } => {
                    let Some(spec) = self.engine.spec(handle).cloned() else {
                        continue;
                    };
                    let result = self
                        .control
                        .subscribe(self.channel, &spec, &self.settings)
                        .await;
                    let out = match result {
                        Ok(reply) => self.engine.on_subscribed(handle, reply),
                        Err(error) => self.engine.on_subscribe_failed(handle, error),
                    };
                    self.sync_shared();
                    let closing = self.deliver_outcomes(out.outcomes);
                    effects.extend(out.effects);
                    effects.extend(closing);
                }
            }
        }
    }

    fn deliver_outcomes(&mut self, outcomes: Vec<Outcome>) -> Vec<Effect> {
        let mut effects = Vec::new();
        for outcome in outcomes {
            match outcome {
                Outcome::Initial { handle, snapshot } => {
                    let failed = match self.senders.get_mut(&handle) {
                        Some(sender) => match sender.initial.take() {
                            Some(initial) => initial.send(Ok(snapshot)).is_err(),
                            None => false,
                        },
                        None => true,
                    };
                    if failed {
                        effects.extend(self.close_handle(handle));
                    }
                }
                Outcome::Delivery { handle, delivery } => {
                    let failed = match self.senders.get(&handle) {
                        Some(sender) => !matches!(sender.updates.try_send(Ok(delivery)), Ok(())),
                        None => true,
                    };
                    if failed {
                        effects.extend(self.close_handle(handle));
                    }
                }
                Outcome::Error { handle, error } => {
                    if let Some(mut sender) = self.senders.remove(&handle) {
                        if let Some(initial) = sender.initial.take() {
                            let _ = initial.send(Err(error));
                        } else {
                            let _ = sender.updates.try_send(Err(error));
                        }
                    }
                }
            }
        }
        effects
    }

    fn close_handle(&mut self, handle: u64) -> Vec<Effect> {
        if self.senders.remove(&handle).is_none() {
            return Vec::new();
        }
        let out = self.engine.remove_subscription(handle);
        self.sync_shared();
        out.effects
    }
}

enum Next {
    Command(Option<Command>),
    Event(Option<Event>),
}

async fn reader_loop(
    url: String,
    channel: i64,
    shared: Arc<Shared>,
    events: mpsc::UnboundedSender<Event>,
) {
    let mut client = match connect_pg(&url).await {
        Ok(client) => client,
        Err(error) => {
            let _ = events.send(Event::Fatal(format!("live reader connect failed: {error}")));
            return;
        }
    };
    loop {
        if shared.stopped.load(Ordering::Relaxed) {
            return;
        }
        if !shared.started.load(Ordering::Relaxed) {
            sleep(Duration::from_millis(20)).await;
            continue;
        }
        let after = shared.after.load(Ordering::Relaxed);
        let epoch = shared.epoch.load(Ordering::Relaxed);
        let params: [&(dyn ToSql + Sync); 4] = [&channel, &after, &NEXT_WAIT_MS, &epoch];
        match client.query(NEXT_SQL, &params).await {
            Ok(rows) => {
                let mut wire = Vec::with_capacity(rows.len());
                for row in rows {
                    let parsed = (|| -> Result<WireRow> {
                        Ok(WireRow {
                            seq: row.try_get::<_, i64>(0).map_err(Error::from_pg)?,
                            sub: row.try_get::<_, i64>(1).map_err(Error::from_pg)?,
                            body: row.try_get::<_, String>(2).map_err(Error::from_pg)?,
                        })
                    })();
                    match parsed {
                        Ok(row) => wire.push(row),
                        Err(error) => {
                            let _ = events
                                .send(Event::Fatal(format!("invalid kyber.next row: {error}")));
                            return;
                        }
                    }
                }
                if events.send(Event::Rows { epoch, rows: wire }).is_err() {
                    return;
                }
            }
            Err(error) => {
                if shared.stopped.load(Ordering::Relaxed) {
                    return;
                }
                if error.as_db_error().is_some() {
                    let _ = events.send(Event::Fatal(format!("kyber.next failed: {error}")));
                    return;
                }
                sleep(Duration::from_millis(200)).await;
                loop {
                    if shared.stopped.load(Ordering::Relaxed) {
                        return;
                    }
                    match connect_pg(&url).await {
                        Ok(connected) => {
                            client = connected;
                            break;
                        }
                        Err(_) => sleep(Duration::from_millis(200)).await,
                    }
                }
            }
        }
    }
}

fn random_channel() -> i64 {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64;
    let pid = u64::from(std::process::id());
    let counter = COUNTER.fetch_add(1, Ordering::Relaxed);
    let mut mixed = nanos
        ^ pid.wrapping_mul(0x9e37_79b9_7f4a_7c15)
        ^ counter.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    mixed ^= mixed >> 30;
    mixed = mixed.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    mixed ^= mixed >> 27;
    mixed = mixed.wrapping_mul(0x94d0_49bb_1331_11eb);
    mixed ^= mixed >> 31;
    let channel = mixed & 0x7fff_ffff_ffff_ffff;
    if channel == 0 { 1 } else { channel as i64 }
}

pub struct LiveClient {
    command_tx: mpsc::UnboundedSender<Command>,
    next_handle: AtomicU64,
    manager_abort: AbortHandle,
    reader_abort: AbortHandle,
}

impl LiveClient {
    pub async fn connect(url: &str) -> Result<Self> {
        let mut control = Control::connect(url).await?;
        let settings = control.load_settings().await?;
        let channel = random_channel();
        let shared = Arc::new(Shared {
            after: AtomicI64::new(0),
            epoch: AtomicI64::new(0),
            started: AtomicBool::new(false),
            stopped: AtomicBool::new(false),
        });
        let (command_tx, command_rx) = mpsc::unbounded_channel();
        let (event_tx, event_rx) = mpsc::unbounded_channel();
        let manager = Manager {
            engine: Engine::new(),
            control,
            settings,
            channel,
            shared: Arc::clone(&shared),
            senders: HashMap::new(),
        };
        let manager_task = tokio::spawn(manager.run(command_rx, event_rx));
        let manager_abort = manager_task.abort_handle();
        let reader_task = tokio::spawn(reader_loop(url.to_string(), channel, shared, event_tx));
        let reader_abort = reader_task.abort_handle();
        Ok(Self {
            command_tx,
            next_handle: AtomicU64::new(1),
            manager_abort,
            reader_abort,
        })
    }

    pub async fn subscribe(
        &self,
        query: impl Into<String>,
        params: Vec<Option<String>>,
    ) -> Result<LiveSubscription> {
        self.subscribe_with(query, params, SubscriptionOptions::default())
            .await
    }

    pub async fn subscribe_with(
        &self,
        query: impl Into<String>,
        params: Vec<Option<String>>,
        options: SubscriptionOptions,
    ) -> Result<LiveSubscription> {
        let handle = self.next_handle.fetch_add(1, Ordering::Relaxed);
        let (initial_tx, initial_rx) = oneshot::channel();
        let (ready_tx, ready_rx) = oneshot::channel();
        let spec = SubSpec {
            query: query.into(),
            params,
            settings: options.settings,
            as_role: options.as_role,
            key_columns: options.key_columns,
        };
        self.command_tx
            .send(Command::Subscribe {
                handle,
                spec,
                initial: initial_tx,
                ready: ready_tx,
            })
            .map_err(|_| Error::protocol("live client is closed"))?;
        let updates = ready_rx
            .await
            .map_err(|_| Error::protocol("live client stopped before subscribing"))?;
        let initial = initial_rx
            .await
            .map_err(|_| Error::protocol("live client stopped before the first result"))??;
        Ok(LiveSubscription {
            handle,
            initial,
            updates,
            command_tx: self.command_tx.clone(),
            active: true,
        })
    }

    pub async fn close(self) -> Result<()> {
        let (ack_tx, ack_rx) = oneshot::channel();
        if self
            .command_tx
            .send(Command::Shutdown { ack: ack_tx })
            .is_ok()
        {
            ack_rx
                .await
                .map_err(|_| Error::protocol("live client manager stopped"))?;
        }
        self.reader_abort.abort();
        Ok(())
    }
}

impl Drop for LiveClient {
    fn drop(&mut self) {
        self.manager_abort.abort();
        self.reader_abort.abort();
    }
}

pub struct LiveSubscription {
    handle: u64,
    initial: Snapshot,
    updates: mpsc::Receiver<Result<Delivery>>,
    command_tx: mpsc::UnboundedSender<Command>,
    active: bool,
}

impl LiveSubscription {
    pub fn initial_snapshot(&self) -> &Snapshot {
        &self.initial
    }

    pub fn snapshot(&self) -> &Snapshot {
        &self.initial
    }

    pub async fn next(&mut self) -> Option<Result<Delivery>> {
        self.updates.recv().await
    }

    pub async fn unsubscribe(mut self) -> Result<()> {
        if !self.active {
            return Ok(());
        }
        self.active = false;
        let (ack_tx, ack_rx) = oneshot::channel();
        self.command_tx
            .send(Command::Unsubscribe {
                handle: self.handle,
                ack: Some(ack_tx),
            })
            .map_err(|_| Error::protocol("live client is closed"))?;
        ack_rx
            .await
            .map_err(|_| Error::protocol("live client stopped during unsubscribe"))?
    }
}

impl Drop for LiveSubscription {
    fn drop(&mut self) {
        if self.active {
            let _ = self.command_tx.send(Command::Unsubscribe {
                handle: self.handle,
                ack: None,
            });
        }
    }
}
