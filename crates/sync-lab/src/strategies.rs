use std::collections::{BTreeMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures_util::stream::{self, StreamExt};
use kyber_client::{LiveClient, Snapshot, SubscriptionOptions};
use serde_json::{Value, json};
use tokio::sync::{mpsc, watch};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_postgres::{AsyncMessage, Client, NoTls};

use crate::Result;
use crate::broker::MemoryBroker;
use crate::db::{Lab, connect_client, pg_config, query_client_state};
use crate::mailbox::{BoundedMailbox, MailboxStats};
use crate::metrics::{CollectorSummary, MetricsCollector};
use crate::state::{ObservedState, VIEWERS, columns_for, equivalent_groups};
use crate::trace::{QueryKind, ScenarioKind, Trace, generate_trace};

#[derive(Clone, Debug)]
pub struct ScenarioConfig {
    pub url: String,
    pub kind: ScenarioKind,
    pub seed: u64,
    pub updates: u64,
    pub interval_ms: u64,
    pub poll_interval_ms: u64,
    pub slow_delay_ms: u64,
    pub queue_capacity: usize,
    pub timeout_ms: u64,
}

impl ScenarioConfig {
    pub fn validate(&self) -> std::result::Result<(), String> {
        if self.url.trim().is_empty() {
            return Err("--url must not be empty".to_string());
        }
        if !(1..=10_000).contains(&self.updates) {
            return Err("--updates must be between 1 and 10000".to_string());
        }
        if self.kind == ScenarioKind::Recovery && self.updates < 4 {
            return Err("--updates must be at least 4 for recovery".to_string());
        }
        if !(1..=1_000).contains(&self.interval_ms) {
            return Err("--interval-ms must be between 1 and 1000".to_string());
        }
        if !(1..=1_000).contains(&self.poll_interval_ms) {
            return Err("--poll-interval-ms must be between 1 and 1000".to_string());
        }
        if self.slow_delay_ms > 10_000 {
            return Err("--slow-delay-ms must be <= 10000".to_string());
        }
        if !(1..=1024).contains(&self.queue_capacity) {
            return Err("--queue-capacity must be between 1 and 1024".to_string());
        }
        if !(100..=120_000).contains(&self.timeout_ms) {
            return Err("--timeout-ms must be between 100 and 120000".to_string());
        }
        Ok(())
    }
}

struct RunContext {
    collector: Arc<MetricsCollector>,
    mailboxes: BTreeMap<usize, Arc<BoundedMailbox<ObservedState>>>,
    consumers: Vec<JoinHandle<()>>,
}

impl RunContext {
    fn new(cfg: &ScenarioConfig) -> Self {
        let collector = Arc::new(MetricsCollector::new());
        let mut mailboxes = BTreeMap::new();
        let mut consumers = Vec::with_capacity(VIEWERS.len());
        for viewer in VIEWERS {
            let mailbox = Arc::new(BoundedMailbox::new(cfg.queue_capacity));
            let consumer_mailbox = Arc::clone(&mailbox);
            let consumer_collector = Arc::clone(&collector);
            let slow_ms = if cfg.kind == ScenarioKind::SlowReader && viewer.id == 2 {
                cfg.slow_delay_ms
            } else {
                0
            };
            let handle = tokio::spawn(async move {
                while let Some(state) = consumer_mailbox.pop().await {
                    if slow_ms > 0 {
                        tokio::time::sleep(Duration::from_millis(slow_ms)).await;
                    }
                    consumer_collector.record_observation(viewer.id, state, Instant::now());
                }
            });
            mailboxes.insert(viewer.id, mailbox);
            consumers.push(handle);
        }
        Self {
            collector,
            mailboxes,
            consumers,
        }
    }

    fn mailbox_stats(&self) -> BTreeMap<usize, MailboxStats> {
        self.mailboxes
            .iter()
            .map(|(id, mailbox)| (*id, mailbox.stats()))
            .collect()
    }

    async fn close_consumers(self) {
        for mailbox in self.mailboxes.values() {
            mailbox.close();
        }
        for mut handle in self.consumers {
            let abort = handle.abort_handle();
            if timeout(Duration::from_secs(2), &mut handle).await.is_err() {
                abort.abort();
            }
        }
    }
}

enum RecoveryAction {
    None,
    TerminateApp(String),
    BumpGeneration(watch::Sender<u64>),
    MemoryDisconnect(Arc<MemoryBroker>, usize),
    MemoryReconnect(Arc<MemoryBroker>, usize),
}

async fn trigger_disconnect(action: &RecoveryAction, lab: &Lab, collector: &Arc<MetricsCollector>) {
    match action {
        RecoveryAction::None => {}
        RecoveryAction::TerminateApp(app) => {
            if let Err(_error) = lab.terminate_app(app).await {
                collector.inc_error();
            }
        }
        RecoveryAction::BumpGeneration(tx) => {
            let next = tx.borrow().saturating_add(1);
            let _ = tx.send(next);
        }
        RecoveryAction::MemoryDisconnect(broker, viewer) => {
            broker.disconnect(*viewer);
        }
        RecoveryAction::MemoryReconnect(_, _) => {}
    }
}

fn trigger_reconnect(action: &RecoveryAction, collector: &Arc<MetricsCollector>) {
    if let RecoveryAction::MemoryReconnect(broker, viewer) = action {
        broker.reconnect(*viewer);
        collector.inc_reconnect();
    }
}

async fn wait_shutdown(rx: &mut watch::Receiver<bool>) {
    loop {
        if *rx.borrow() {
            return;
        }
        if rx.changed().await.is_err() {
            return;
        }
    }
}

async fn sleep_or_shutdown(rx: &mut watch::Receiver<bool>, duration: Duration) -> bool {
    tokio::select! {
        _ = tokio::time::sleep(duration) => true,
        _ = wait_shutdown(rx) => false,
    }
}

struct TraceDrive {
    delivered: u64,
    span: Duration,
    first_write: Option<Instant>,
}

async fn drive_trace(
    lab: &Lab,
    trace: &Trace,
    collector: &Arc<MetricsCollector>,
    disconnect: &RecoveryAction,
    reconnect: &RecoveryAction,
    memory: Option<&MemoryBroker>,
) -> Result<TraceDrive> {
    let mut delivered = 0u64;
    let mut first_write = None;
    let mut last_write = None;
    for step in &trace.steps {
        if step.delay_ms > 0 {
            tokio::time::sleep(Duration::from_millis(step.delay_ms)).await;
        }
        let at = Instant::now();
        if first_write.is_none() {
            first_write = Some(at);
        }
        collector.record_write(step.seq, &step.group, at);
        match lab.apply_step(step).await {
            Ok(()) => {
                delivered += 1;
                if let Some(broker) = memory {
                    broker.apply_step(step);
                }
            }
            Err(error) => {
                eprintln!("sync-lab write step {} failed: {error}", step.seq);
                collector.inc_error();
            }
        }
        if trace.recovery_at == Some(step.seq) {
            trigger_disconnect(disconnect, lab, collector).await;
        }
        if trace.reconnect_at == Some(step.seq) {
            trigger_reconnect(reconnect, collector);
        }
        last_write = Some(Instant::now());
    }
    let span = match (first_write, last_write) {
        (Some(start), Some(end)) => end.saturating_duration_since(start),
        _ => Duration::ZERO,
    };
    Ok(TraceDrive {
        delivered,
        span,
        first_write,
    })
}

async fn wait_initial(collector: &MetricsCollector, timeout_ms: u64) -> Result<()> {
    let deadline = Instant::now() + Duration::from_millis(timeout_ms);
    while !collector.all_initialized() {
        if Instant::now() >= deadline {
            return Err("timed out waiting for initial authorized snapshots".into());
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    Ok(())
}

async fn wait_convergence(
    collector: &MetricsCollector,
    expected: &BTreeMap<usize, ObservedState>,
    timeout_ms: u64,
) -> bool {
    let deadline = Instant::now() + Duration::from_millis(timeout_ms);
    while !collector.all_final_equal(expected) {
        if Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    true
}

async fn join_adapters(handles: Vec<JoinHandle<()>>) {
    for mut handle in handles {
        let abort = handle.abort_handle();
        if timeout(Duration::from_secs(2), &mut handle).await.is_err() {
            abort.abort();
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn strategy_json(
    name: &str,
    delivery_model: &str,
    durable: bool,
    live_subscriptions: usize,
    summary: &CollectorSummary,
    converged: bool,
    convergence_ms: Option<f64>,
    span: Duration,
    mailbox_stats: &BTreeMap<usize, MailboxStats>,
) -> Value {
    let span_secs = span.as_secs_f64().max(1e-9);
    let queue_max = mailbox_stats.values().map(|s| s.max_len).max().unwrap_or(0);
    let queue_capacity = mailbox_stats
        .values()
        .map(|s| s.capacity)
        .max()
        .unwrap_or(0);
    let mailbox_dropped: u64 = mailbox_stats.values().map(|s| s.dropped).sum();
    let final_match = summary.final_match && converged;
    let divergences = summary
        .divergences
        .saturating_add(u64::from(!summary.final_match));
    let viewers: Vec<Value> = summary
        .viewers
        .iter()
        .map(|viewer| {
            let stats = mailbox_stats
                .get(&viewer.viewer)
                .copied()
                .unwrap_or_default();
            json!({
                "viewer": viewer.viewer,
                "group": viewer.group,
                "final_match": viewer.final_match,
                "authorized": viewer.authorized,
                "monotonic": viewer.monotonic,
                "divergences": viewer.divergences,
                "observed_updates": viewer.observed_updates,
                "coalesced": viewer.coalesced,
                "backlog_max": viewer.backlog_max,
                "snapshots": viewer.snapshots,
                "queue_max": stats.max_len,
                "mailbox_dropped": stats.dropped,
                "latency_samples": viewer.latency.samples,
                "latency_p50_ms": viewer.latency.p50_ms,
                "latency_p95_ms": viewer.latency.p95_ms,
                "latency_p99_ms": viewer.latency.p99_ms,
            })
        })
        .collect();
    json!({
        "strategy": name,
        "delivery_model": delivery_model,
        "durable": durable,
        "live_subscriptions": live_subscriptions,
        "offered": summary.offered,
        "delivered": summary.delivered,
        "observed": summary.observed,
        "offered_rate_hz": summary.offered as f64 / span_secs,
        "delivered_rate_hz": summary.delivered as f64 / span_secs,
        "observed_rate_hz": summary.observed as f64 / span_secs,
        "observed_effects": summary.observed_effects,
        "measurement_span_ms": span.as_secs_f64() * 1000.0,
        "latency_samples": summary.latency.samples,
        "latency_p50_ms": summary.latency.p50_ms,
        "latency_p95_ms": summary.latency.p95_ms,
        "latency_p99_ms": summary.latency.p99_ms,
        "backlog_max": summary.backlog_max,
        "queue_max": queue_max,
        "queue_capacity": queue_capacity,
        "mailbox_dropped": mailbox_dropped,
        "coalesced": summary.coalesced,
        "errors": summary.errors,
        "reconnects": summary.reconnects,
        "converged": converged,
        "convergence_ms": convergence_ms,
        "final_fresh_select_match": final_match,
        "correctness": {
            "final_match": final_match,
            "authorized": summary.authorized,
            "monotonic": summary.monotonic,
            "divergences": divergences,
        },
        "viewers": viewers,
    })
}

#[allow(clippy::too_many_arguments)]
async fn finish_strategy(
    cfg: &ScenarioConfig,
    lab: &Lab,
    kind: QueryKind,
    ctx: RunContext,
    drive: TraceDrive,
    shut_tx: watch::Sender<bool>,
    adapters: Vec<JoinHandle<()>>,
    name: &'static str,
    delivery_model: &str,
    durable: bool,
    live_subscriptions: usize,
) -> Result<Value> {
    let offered = cfg.updates;
    let expected = lab.fresh_expected(kind).await?;
    let converged = wait_convergence(&ctx.collector, &expected, cfg.timeout_ms).await;
    if !converged {
        for viewer in VIEWERS {
            if let Some(expected_state) = expected.get(&viewer.id) {
                let actual = ctx.collector.last_canonical(viewer.id);
                let expected_text = Some(expected_state.canonical_text());
                if actual != expected_text {
                    eprintln!(
                        "sync-lab {name} viewer {} mismatch\nactual={actual:?}\nexpected={expected_text:?}",
                        viewer.id
                    );
                }
            }
        }
    }
    let convergence_ms = if converged {
        drive.first_write.map(|start| {
            Instant::now()
                .saturating_duration_since(start)
                .as_secs_f64()
                * 1000.0
        })
    } else {
        None
    };
    let _ = shut_tx.send(true);
    join_adapters(adapters).await;
    let mailbox_stats = ctx.mailbox_stats();
    let collector = Arc::clone(&ctx.collector);
    ctx.close_consumers().await;
    let summary = collector.summarize(offered, drive.delivered, &expected);
    Ok(strategy_json(
        name,
        delivery_model,
        durable,
        live_subscriptions,
        &summary,
        converged,
        convergence_ms,
        drive.span,
        &mailbox_stats,
    ))
}

#[allow(clippy::too_many_arguments)]
async fn polling_task(
    url: String,
    app: String,
    sql: String,
    kind: QueryKind,
    group: &'static str,
    poll_interval_ms: u64,
    mailbox: Arc<BoundedMailbox<ObservedState>>,
    collector: Arc<MetricsCollector>,
    mut shutdown: watch::Receiver<bool>,
) {
    loop {
        if *shutdown.borrow() {
            return;
        }
        let client = match connect_client(&url, &app).await {
            Ok(client) => client,
            Err(_) => {
                collector.inc_error();
                if !sleep_or_shutdown(&mut shutdown, Duration::from_millis(30)).await {
                    return;
                }
                continue;
            }
        };
        let mut ticker = tokio::time::interval(Duration::from_millis(poll_interval_ms));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                _ = wait_shutdown(&mut shutdown) => return,
                _ = ticker.tick() => {
                    if client.is_closed() {
                        collector.inc_reconnect();
                        break;
                    }
                    match query_client_state(&client, &sql, kind, group).await {
                        Ok(state) => {
                            mailbox.push(state);
                        }
                        Err(_) => {
                            if *shutdown.borrow() {
                                return;
                            }
                            collector.inc_error();
                            collector.inc_reconnect();
                            break;
                        }
                    }
                }
            }
        }
        drop(client);
        if !sleep_or_shutdown(&mut shutdown, Duration::from_millis(20)).await {
            return;
        }
    }
}

async fn run_polling(cfg: &ScenarioConfig, lab: &Lab, trace: &Trace) -> Result<Value> {
    let ctx = RunContext::new(cfg);
    let kind = trace.kind.query_kind();
    let sql = lab.query_sql(kind);
    let (shut_tx, shut_rx) = watch::channel(false);
    let mut adapters = Vec::new();
    for viewer in VIEWERS {
        let app = lab.app_name(&format!("poll_{}", viewer.id));
        adapters.push(tokio::spawn(polling_task(
            cfg.url.clone(),
            app,
            sql.clone(),
            kind,
            viewer.group,
            cfg.poll_interval_ms,
            Arc::clone(&ctx.mailboxes[&viewer.id]),
            Arc::clone(&ctx.collector),
            shut_rx.clone(),
        )));
    }
    wait_initial(&ctx.collector, cfg.timeout_ms).await?;
    let disconnect = if trace.recovery_at.is_some() {
        RecoveryAction::TerminateApp(lab.app_name("poll_1"))
    } else {
        RecoveryAction::None
    };
    let drive = drive_trace(
        lab,
        trace,
        &ctx.collector,
        &disconnect,
        &RecoveryAction::None,
        None,
    )
    .await?;
    let model = format!(
        "bounded polling every {} ms + authorized SELECT",
        cfg.poll_interval_ms
    );
    finish_strategy(
        cfg, lab, kind, ctx, drive, shut_tx, adapters, "polling", &model, true, 0,
    )
    .await
}

enum ListenEvent {
    Notification(String),
    Closed,
}

async fn connect_listener(
    url: &str,
    app: &str,
    channel: &str,
) -> Result<(Client, mpsc::UnboundedReceiver<ListenEvent>, JoinHandle<()>)> {
    let config = pg_config(url, app)?;
    let (client, mut connection) = config.connect(NoTls).await?;
    let (tx, rx) = mpsc::unbounded_channel();
    let handle = tokio::spawn(async move {
        let mut messages = stream::poll_fn(move |cx| connection.poll_message(cx));
        while let Some(message) = messages.next().await {
            match message {
                Ok(AsyncMessage::Notification(notification)) => {
                    if tx
                        .send(ListenEvent::Notification(
                            notification.payload().to_string(),
                        ))
                        .is_err()
                    {
                        return;
                    }
                }
                Ok(_) => {}
                Err(_) => {
                    let _ = tx.send(ListenEvent::Closed);
                    return;
                }
            }
        }
        let _ = tx.send(ListenEvent::Closed);
    });
    if let Err(error) = client.batch_execute(&format!("LISTEN {channel}")).await {
        handle.abort();
        return Err(error.into());
    }
    Ok((client, rx, handle))
}

async fn select_with_reconnect(
    slot: &mut Option<Client>,
    url: &str,
    app: &str,
    sql: &str,
    kind: QueryKind,
    group: &str,
) -> Result<ObservedState> {
    if slot.as_ref().is_some_and(|client| client.is_closed()) {
        *slot = None;
    }
    if slot.is_none() {
        *slot = Some(connect_client(url, app).await?);
    }
    let client = slot.as_ref().expect("query client initialized");
    match query_client_state(client, sql, kind, group).await {
        Ok(state) => Ok(state),
        Err(first_error) => {
            *slot = None;
            match connect_client(url, app).await {
                Ok(fresh) => {
                    let result = query_client_state(&fresh, sql, kind, group).await;
                    *slot = Some(fresh);
                    result
                }
                Err(_) => Err(first_error),
            }
        }
    }
}

struct ListenState {
    url: String,
    app: String,
    channel: String,
    sql: String,
    kind: QueryKind,
    query_apps: BTreeMap<usize, String>,
    query_clients: BTreeMap<usize, Option<Client>>,
    mailboxes: BTreeMap<usize, Arc<BoundedMailbox<ObservedState>>>,
    collector: Arc<MetricsCollector>,
}

impl ListenState {
    async fn refresh(&mut self, groups: Option<&HashSet<String>>) {
        for viewer in VIEWERS {
            if let Some(groups) = groups
                && !groups.contains(viewer.group)
            {
                continue;
            }
            let Some(app) = self.query_apps.get(&viewer.id).cloned() else {
                continue;
            };
            let slot = self.query_clients.entry(viewer.id).or_insert(None);
            match select_with_reconnect(slot, &self.url, &app, &self.sql, self.kind, viewer.group)
                .await
            {
                Ok(state) => {
                    if let Some(mailbox) = self.mailboxes.get(&viewer.id) {
                        mailbox.push(state);
                    }
                }
                Err(_) => self.collector.inc_error(),
            }
        }
    }
}

async fn listen_task(mut state: ListenState, mut shutdown: watch::Receiver<bool>) {
    loop {
        if *shutdown.borrow() {
            break;
        }
        match connect_listener(&state.url, &state.app, &state.channel).await {
            Ok((listener_client, mut events, conn_handle)) => {
                state.refresh(None).await;
                loop {
                    tokio::select! {
                        _ = wait_shutdown(&mut shutdown) => {
                            conn_handle.abort();
                            drop(listener_client);
                            return;
                        }
                        event = events.recv() => {
                            match event {
                                Some(ListenEvent::Notification(payload)) => {
                                    let mut groups = HashSet::new();
                                    groups.insert(payload);
                                    state.refresh(Some(&groups)).await;
                                }
                                Some(ListenEvent::Closed) | None => {
                                    state.collector.inc_reconnect();
                                    break;
                                }
                            }
                        }
                    }
                }
                conn_handle.abort();
                drop(listener_client);
                if !sleep_or_shutdown(&mut shutdown, Duration::from_millis(20)).await {
                    return;
                }
            }
            Err(_) => {
                state.collector.inc_error();
                if !sleep_or_shutdown(&mut shutdown, Duration::from_millis(40)).await {
                    return;
                }
            }
        }
    }
}

async fn run_listen_notify(cfg: &ScenarioConfig, lab: &Lab, trace: &Trace) -> Result<Value> {
    let ctx = RunContext::new(cfg);
    let kind = trace.kind.query_kind();
    let (shut_tx, shut_rx) = watch::channel(false);
    let state = ListenState {
        url: cfg.url.clone(),
        app: lab.app_name("listen"),
        channel: lab.channel.clone(),
        sql: lab.query_sql(kind),
        kind,
        query_apps: VIEWERS
            .iter()
            .map(|viewer| (viewer.id, lab.app_name(&format!("lq_{}", viewer.id))))
            .collect(),
        query_clients: BTreeMap::new(),
        mailboxes: ctx.mailboxes.clone(),
        collector: Arc::clone(&ctx.collector),
    };
    let handle = tokio::spawn(listen_task(state, shut_rx));
    wait_initial(&ctx.collector, cfg.timeout_ms).await?;
    let disconnect = if trace.recovery_at.is_some() {
        RecoveryAction::TerminateApp(lab.app_name("listen"))
    } else {
        RecoveryAction::None
    };
    let drive = drive_trace(
        lab,
        trace,
        &ctx.collector,
        &disconnect,
        &RecoveryAction::None,
        None,
    )
    .await?;
    finish_strategy(
        cfg,
        lab,
        kind,
        ctx,
        drive,
        shut_tx,
        vec![handle],
        "listen_notify",
        "LISTEN/NOTIFY trigger + authorized SELECT refresh",
        true,
        0,
    )
    .await
}

fn snapshot_state(snapshot: &Snapshot) -> ObservedState {
    let columns: Vec<String> = snapshot
        .columns
        .iter()
        .map(|column| column.name.clone())
        .collect();
    let rows: Vec<Vec<Option<String>>> =
        snapshot.rows.iter().map(|row| row.values.clone()).collect();
    ObservedState::from_rows(&columns, rows)
}

struct KyberUnit {
    group: &'static str,
    targets: Vec<usize>,
}

#[allow(clippy::too_many_arguments)]
async fn kyber_session(
    url: &str,
    sql: &str,
    kind: QueryKind,
    group: &str,
    targets: &[usize],
    mailboxes: &BTreeMap<usize, Arc<BoundedMailbox<ObservedState>>>,
    collector: &Arc<MetricsCollector>,
    shutdown: &mut watch::Receiver<bool>,
    recovery: &mut watch::Receiver<u64>,
    current_gen: u64,
) -> u8 {
    let client = match LiveClient::connect(url).await {
        Ok(client) => client,
        Err(_) => {
            if !*shutdown.borrow() {
                collector.inc_error();
            }
            return 2;
        }
    };
    let options = match kind {
        QueryKind::Simple => SubscriptionOptions::new().key_columns(["id"]),
        QueryKind::Complex => SubscriptionOptions::new().key_columns(["group_key"]),
    };
    let mut subscription = match client
        .subscribe_with(sql, vec![Some(group.to_string())], options)
        .await
    {
        Ok(subscription) => subscription,
        Err(_) => {
            if !*shutdown.borrow() {
                collector.inc_error();
            }
            let _ = client.close().await;
            return 2;
        }
    };
    let push = |state: ObservedState| {
        for target in targets {
            if let Some(mailbox) = mailboxes.get(target) {
                mailbox.push(state.clone());
            }
        }
    };
    push(snapshot_state(subscription.initial_snapshot()));
    let exit = loop {
        let generation_changed = {
            let current = *recovery.borrow();
            current != current_gen
        };
        if generation_changed {
            collector.inc_reconnect();
            break 1;
        }
        tokio::select! {
            _ = wait_shutdown(shutdown) => break 0,
            _ = wait_generation(recovery, current_gen) => {
                collector.inc_reconnect();
                break 1;
            }
            delivery = subscription.next() => {
                match delivery {
                    Some(Ok(delivery)) => push(snapshot_state(&delivery.snapshot)),
                    Some(Err(_)) | None => {
                        if !*shutdown.borrow() {
                            collector.inc_error();
                            collector.inc_reconnect();
                        }
                        break 2;
                    }
                }
            }
        }
    };
    let _ = subscription.unsubscribe().await;
    let _ = client.close().await;
    exit
}

async fn wait_generation(rx: &mut watch::Receiver<u64>, current: u64) {
    loop {
        if *rx.borrow() != current {
            return;
        }
        if rx.changed().await.is_err() {
            return;
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn kyber_task(
    url: String,
    sql: String,
    kind: QueryKind,
    unit: KyberUnit,
    mailboxes: BTreeMap<usize, Arc<BoundedMailbox<ObservedState>>>,
    collector: Arc<MetricsCollector>,
    mut shutdown: watch::Receiver<bool>,
    mut recovery: watch::Receiver<u64>,
) {
    let mut current_gen = *recovery.borrow();
    loop {
        if *shutdown.borrow() {
            return;
        }
        let exit = kyber_session(
            &url,
            &sql,
            kind,
            unit.group,
            &unit.targets,
            &mailboxes,
            &collector,
            &mut shutdown,
            &mut recovery,
            current_gen,
        )
        .await;
        match exit {
            0 => return,
            1 => {
                current_gen = *recovery.borrow();
                // A requested reconnect resubscribes immediately.
            }
            _ => {
                if !sleep_or_shutdown(&mut shutdown, Duration::from_millis(40)).await {
                    return;
                }
            }
        }
    }
}

async fn run_kyber(cfg: &ScenarioConfig, lab: &Lab, trace: &Trace, shared: bool) -> Result<Value> {
    let ctx = RunContext::new(cfg);
    let kind = trace.kind.query_kind();
    let sql = lab.query_sql(kind);
    let (shut_tx, shut_rx) = watch::channel(false);
    let units: Vec<KyberUnit> = if shared {
        equivalent_groups()
            .into_iter()
            .map(|(group, targets)| KyberUnit { group, targets })
            .collect()
    } else {
        VIEWERS
            .iter()
            .map(|viewer| KyberUnit {
                group: viewer.group,
                targets: vec![viewer.id],
            })
            .collect()
    };
    let live_subscriptions = units.len();
    let mut adapters = Vec::with_capacity(units.len());
    let mut recovery_tx: Option<watch::Sender<u64>> = None;
    let mut keep_senders = Vec::with_capacity(units.len());
    for unit in units {
        let (rec_tx, rec_rx) = watch::channel(0u64);
        let is_recovery_target = unit.group == "alpha";
        keep_senders.push(rec_tx.clone());
        if is_recovery_target && recovery_tx.is_none() {
            recovery_tx = Some(rec_tx);
        }
        adapters.push(tokio::spawn(kyber_task(
            cfg.url.clone(),
            sql.clone(),
            kind,
            unit,
            ctx.mailboxes.clone(),
            Arc::clone(&ctx.collector),
            shut_rx.clone(),
            rec_rx,
        )));
    }
    wait_initial(&ctx.collector, cfg.timeout_ms).await?;
    let disconnect = if trace.recovery_at.is_some() {
        if let Some(tx) = recovery_tx {
            RecoveryAction::BumpGeneration(tx)
        } else {
            RecoveryAction::None
        }
    } else {
        RecoveryAction::None
    };
    let drive = drive_trace(
        lab,
        trace,
        &ctx.collector,
        &disconnect,
        &RecoveryAction::None,
        None,
    )
    .await?;
    let (name, model) = if shared {
        (
            "kyber_shared",
            "one Kyber SQL subscription per equivalent authorization group",
        )
    } else {
        ("kyber_individual", "one Kyber SQL subscription per viewer")
    };
    let result = finish_strategy(
        cfg,
        lab,
        kind,
        ctx,
        drive,
        shut_tx,
        adapters,
        name,
        model,
        true,
        live_subscriptions,
    )
    .await;
    drop(keep_senders);
    result
}

async fn run_memory(cfg: &ScenarioConfig, lab: &Lab, trace: &Trace) -> Result<Value> {
    let ctx = RunContext::new(cfg);
    let kind = trace.kind.query_kind();
    let broker = MemoryBroker::new(kind, ctx.mailboxes.clone());
    let (shut_tx, _shut_rx) = watch::channel(false);
    let disconnect = if trace.recovery_at.is_some() {
        RecoveryAction::MemoryDisconnect(Arc::clone(&broker), 1)
    } else {
        RecoveryAction::None
    };
    let reconnect = if trace.reconnect_at.is_some() {
        RecoveryAction::MemoryReconnect(Arc::clone(&broker), 1)
    } else {
        RecoveryAction::None
    };
    let drive = drive_trace(
        lab,
        trace,
        &ctx.collector,
        &disconnect,
        &reconnect,
        Some(&broker),
    )
    .await?;
    finish_strategy(
        cfg,
        lab,
        kind,
        ctx,
        drive,
        shut_tx,
        Vec::new(),
        "in_memory_reference",
        "in-process versioned state fan-out (non-durable)",
        false,
        0,
    )
    .await
}

pub async fn run_scenario(cfg: ScenarioConfig) -> Result<Value> {
    cfg.validate()?;
    let trace = generate_trace(cfg.kind, cfg.seed, cfg.updates, cfg.interval_ms);
    let lab = Lab::create(&cfg.url).await?;
    let outcome = run_all_strategies(&cfg, &lab, &trace).await;
    let cleanup = lab.cleanup().await;
    let report = outcome?;
    cleanup?;
    Ok(report)
}

async fn run_all_strategies(cfg: &ScenarioConfig, lab: &Lab, trace: &Trace) -> Result<Value> {
    let mut strategies = Vec::new();
    let runs: Vec<(&str, bool)> = vec![
        ("polling", false),
        ("listen_notify", false),
        ("kyber_individual", false),
        ("kyber_shared", false),
        ("memory", true),
    ];
    for (name, is_memory) in runs {
        lab.reset().await?;
        let report = match name {
            "polling" => run_polling(cfg, lab, trace).await?,
            "listen_notify" => run_listen_notify(cfg, lab, trace).await?,
            "kyber_individual" => run_kyber(cfg, lab, trace, false).await?,
            "kyber_shared" => run_kyber(cfg, lab, trace, true).await?,
            _ => run_memory(cfg, lab, trace).await?,
        };
        let _ = is_memory;
        strategies.push(report);
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    let all_converged = strategies
        .iter()
        .all(|s| s["converged"].as_bool() == Some(true));
    let all_correct = strategies.iter().all(|s| {
        s["final_fresh_select_match"].as_bool() == Some(true)
            && s["correctness"]["authorized"].as_bool() == Some(true)
            && s["correctness"]["monotonic"].as_bool() == Some(true)
            && s["correctness"]["divergences"].as_u64() == Some(0)
    });
    let auth = json!({
        "model": "security_barrier authorized view + parameterized group_key filter",
        "all_strategies_query_same_authorized_view": true,
        "viewers": VIEWERS.iter().map(|v| json!({"viewer": v.id, "group": v.group})).collect::<Vec<_>>(),
        "equivalent_groups": equivalent_groups().iter().map(|(group, ids)| {
            json!({"group": group, "viewers": ids})
        }).collect::<Vec<_>>(),
    });
    let config = json!({
        "url": cfg.url,
        "seed": cfg.seed,
        "updates": cfg.updates,
        "interval_ms": cfg.interval_ms,
        "poll_interval_ms": cfg.poll_interval_ms,
        "slow_delay_ms": cfg.slow_delay_ms,
        "queue_capacity": cfg.queue_capacity,
        "timeout_ms": cfg.timeout_ms,
    });
    Ok(json!({
        "trace_version": trace.version,
        "scenario": trace.kind.as_str(),
        "seed": trace.seed,
        "trace_fingerprint": trace.fingerprint,
        "trace_steps": trace.steps.len(),
        "recovery_at": trace.recovery_at,
        "reconnect_at": trace.reconnect_at,
        "query_kind": trace.kind.query_kind().as_str(),
        "columns": columns_for(trace.kind.query_kind()),
        "config": config,
        "authorization": auth,
        "durability": {
            "database_backed": true,
            "strategies": {
                "polling": true,
                "listen_notify": true,
                "kyber_individual": true,
                "kyber_shared": true,
                "in_memory_reference": false
            },
            "note": "The in-memory reference keeps no durable state; losing that process loses its views and history. It is compared under the same trace but is explicitly non-durable."
        },
        "metric_definitions": {
            "offered": "trace updates issued by the deterministic writer",
            "delivered": "updates committed to PostgreSQL and handed to the strategy",
            "observed": "distinct update effects reflected in at least one authorized viewer snapshot",
            "coalesced": "per-viewer update effects first observed together with a newer update",
            "backlog_max": "maximum pending authorized updates not yet observed by a viewer",
            "queue_max": "peak occupancy of the bounded per-viewer delivery mailbox"
        },
        "strategies": strategies,
        "all_converged": all_converged,
        "all_correct": all_correct,
    }))
}
