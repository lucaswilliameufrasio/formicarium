use super::*;
use axum::{
    extract::{DefaultBodyLimit, Request},
    http::{HeaderMap, HeaderValue},
    middleware::{self, Next},
    routing::post,
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    sync::Mutex,
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::sync::{RwLock, Semaphore};

#[derive(Default)]
pub(super) struct Metrics(Mutex<BTreeMap<String, u64>>);
impl Metrics {
    pub fn add(&self, key: &str, n: u64) {
        *self.0.lock().unwrap().entry(key.into()).or_default() += n;
    }
    pub fn reject(&self, code: &str) {
        self.add(&format!("rejected_total{{code=\"{code}\"}}"), 1);
    }
    #[cfg(test)]
    pub fn get(&self, key: &str) -> u64 {
        self.0.lock().unwrap().get(key).copied().unwrap_or(0)
    }
}
fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}
fn hash(s: &str) -> String {
    Sha256::digest(s)
        .iter()
        .map(|x| format!("{x:02x}"))
        .collect()
}
fn secret() -> Result<String, StatusCode> {
    let mut bytes = [0; 32];
    getrandom::fill(&mut bytes).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(bytes.iter().map(|x| format!("{x:02x}")).collect())
}
#[derive(Serialize, Deserialize, Clone)]
struct Grant {
    player: Option<u32>,
    expires: u64,
}
#[derive(Serialize, Deserialize, Clone, Default)]
struct Access {
    host: String,
    invitations: BTreeMap<String, Grant>,
    sessions: BTreeMap<String, Grant>,
}
impl Access {
    fn prune(&mut self) {
        let t = now();
        self.sessions.retain(|_, v| v.expires > t);
        self.invitations.retain(|_, v| v.expires > t);
    }
}

#[test]
fn expiry_removes_invites_and_sessions() {
    let mut a = Access::default();
    let g = Grant {
        player: Some(1),
        expires: now(),
    };
    a.invitations.insert("old".into(), g.clone());
    a.sessions.insert("old".into(), g);
    a.prune();
    assert!(a.sessions.is_empty() && a.invitations.is_empty());
}
struct Room {
    session: SessionHandle,
    store: Option<Store>,
    access: Access,
    generation: Arc<AtomicU64>,
}
#[derive(Clone)]
struct Lobby {
    rooms: Arc<RwLock<BTreeMap<String, Room>>>,
    db: Option<Arc<store::Pool>>,
    config: SessionConfig,
    metrics: Arc<Metrics>,
    demo: bool,
    origin: Vec<String>,
    slots: Arc<Semaphore>,
    rate: u32,
    frame: usize,
    next: Arc<AtomicU64>,
    checkpoint_every: u64,
    journal_retain: Option<u64>,
    batching: Batching,
}
pub(super) struct SocketState {
    pub session: SessionHandle,
    pub config: SessionConfig,
    pub next_client_id: Arc<AtomicU64>,
    pub metrics: Arc<Metrics>,
    pub rate: u32,
    /// Largest batch the room may broadcast at once.
    pub batch_events: usize,
    generation: Arc<AtomicU64>,
    epoch: u64,
    expires: u64,
}
impl SocketState {
    pub fn valid(&self) -> bool {
        self.generation.load(Ordering::Acquire) == self.epoch && self.expires > now()
    }
}
type Api = Result<Json<Value>, StatusCode>;
#[derive(Deserialize)]
struct Name {
    room: String,
}
#[derive(Deserialize)]
struct Host {
    room: String,
    host: String,
    player: Option<u32>,
}
#[derive(Deserialize)]
struct Join {
    invite: String,
}
async fn rooms(State(l): State<Lobby>) -> Json<Vec<String>> {
    Json(l.rooms.read().await.keys().cloned().collect())
}
async fn create(State(l): State<Lobby>, Json(Name { room }): Json<Name>) -> Api {
    if room.is_empty()
        || room.len() > 48
        || !room
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"-_".contains(&c))
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    let mut rooms = l.rooms.write().await;
    if rooms.contains_key(&room) {
        return Err(StatusCode::CONFLICT);
    }
    if rooms.len() >= 64 {
        return Err(StatusCode::TOO_MANY_REQUESTS);
    }
    let host = secret()?;
    let access = Access {
        host: hash(&host),
        ..Default::default()
    };
    let mut state = SessionState::new(l.config).map_err(|_| StatusCode::BAD_REQUEST)?;
    state.metrics = l.metrics.clone();
    let store = l.db.map(|pool| Store {
        db: pool.pick(),
        room: room.clone(),
        checkpoint_every: l.checkpoint_every,
        journal_retain: l.journal_retain,
        compacting: Default::default(),
    });
    if let Some(s) = &store {
        s.create(&state, &serde_json::to_string(&access).unwrap())
            .await
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    }
    let session =
        start(state, store.clone(), l.batching).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    l.metrics.add("rooms", 1);
    rooms.insert(
        room.clone(),
        Room {
            session,
            store,
            access,
            generation: Default::default(),
        },
    );
    Ok(Json(json!({"room":room,"host":host})))
}
impl Room {
    async fn save(&mut self, access: Access) -> Result<(), StatusCode> {
        if let Some(s) = &self.store {
            s.access(&serde_json::to_string(&access).unwrap())
                .await
                .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        }
        self.access = access;
        Ok(())
    }
}
async fn invite(State(l): State<Lobby>, Json(h): Json<Host>) -> Api {
    let mut rooms = l.rooms.write().await;
    let r = rooms.get_mut(&h.room).ok_or(StatusCode::NOT_FOUND)?;
    if hash(&h.host) != r.access.host {
        return Err(StatusCode::FORBIDDEN);
    }
    if h.player
        .is_some_and(|id| !l.config.players.iter().any(|p| p.id == id))
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    let mut a = r.access.clone();
    a.prune();
    if a.invitations.len() + a.sessions.len() >= 256 {
        return Err(StatusCode::TOO_MANY_REQUESTS);
    }
    let invite = secret()?;
    a.invitations.insert(
        hash(&invite),
        Grant {
            player: h.player,
            expires: now() + 600,
        },
    );
    r.save(a).await?;
    Ok(Json(json!({"invite":invite})))
}
async fn join(State(l): State<Lobby>, Json(j): Json<Join>) -> Api {
    let id = hash(&j.invite);
    let mut rooms = l.rooms.write().await;
    let (name, r) = rooms
        .iter_mut()
        .find(|(_, r)| r.access.invitations.contains_key(&id))
        .ok_or(StatusCode::UNAUTHORIZED)?;
    let mut a = r.access.clone();
    a.prune();
    let mut grant = a.invitations.remove(&id).ok_or(StatusCode::UNAUTHORIZED)?;
    grant.expires = now() + 3600;
    let token = secret()?;
    a.sessions.insert(hash(&token), grant);
    r.save(a).await?;
    Ok(Json(json!({"room":name,"token":token})))
}
async fn revoke(State(l): State<Lobby>, Json(h): Json<Host>) -> Api {
    let mut rooms = l.rooms.write().await;
    let r = rooms.get_mut(&h.room).ok_or(StatusCode::NOT_FOUND)?;
    if hash(&h.host) != r.access.host {
        return Err(StatusCode::FORBIDDEN);
    }
    r.save(Access {
        host: r.access.host.clone(),
        ..Default::default()
    })
    .await?;
    r.generation.fetch_add(1, Ordering::Release);
    Ok(Json(json!({"revoked":true})))
}
async fn ws(
    ws: WebSocketUpgrade,
    headers: HeaderMap,
    Query(q): Query<ConnectQuery>,
    State(l): State<Lobby>,
) -> Result<Response, StatusCode> {
    let rooms = l.rooms.read().await;
    let r = rooms
        .get(q.room.as_deref().unwrap_or("default"))
        .ok_or(StatusCode::NOT_FOUND)?;
    let mut upgrade = ws.max_frame_size(l.frame).max_message_size(l.frame);
    let (role, expires) = if l.demo && !headers.contains_key("sec-websocket-protocol") {
        (parse_role(&q, &l.config).map_err(|e| e.0)?, u64::MAX)
    } else {
        if q.role.is_some() || q.id.is_some() {
            return Err(StatusCode::FORBIDDEN);
        }
        let (protocol, token) = headers
            .get("sec-websocket-protocol")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.split_once(','))
            .ok_or(StatusCode::UNAUTHORIZED)?;
        if protocol.trim() != "atlas" {
            return Err(StatusCode::BAD_REQUEST);
        }
        let grant = r
            .access
            .sessions
            .get(&hash(token.trim()))
            .filter(|g| g.expires > now())
            .ok_or(StatusCode::UNAUTHORIZED)?;
        upgrade = upgrade.protocols(["atlas"]);
        (
            grant
                .player
                .map(ClientRole::Player)
                .unwrap_or(ClientRole::Spectator),
            grant.expires,
        )
    };
    let permit = l
        .slots
        .try_acquire_owned()
        .map_err(|_| StatusCode::TOO_MANY_REQUESTS)?;
    let state = SocketState {
        session: r.session.clone(),
        config: l.config,
        next_client_id: l.next,
        metrics: l.metrics.clone(),
        rate: l.rate,
        batch_events: l.batching.max_events,
        generation: r.generation.clone(),
        epoch: r.generation.load(Ordering::Acquire),
        expires,
    };
    Ok(upgrade.on_upgrade(move |socket| async move {
        let _slot = permit;
        let key = match role {
            ClientRole::Player(_) => "players",
            _ => "spectators",
        };
        l.metrics.add(key, 1);
        handle_socket(socket, state, role).await;
        *l.metrics.0.lock().unwrap().get_mut(key).unwrap() -= 1;
    }))
}
async fn metrics(State(l): State<Lobby>, headers: HeaderMap) -> Result<String, StatusCode> {
    if !l.demo {
        let key = std::env::var("FORMICARIUM_METRICS_TOKEN")
            .ok()
            .filter(|v| !v.is_empty())
            .ok_or(StatusCode::FORBIDDEN)?;
        if headers.get("authorization").and_then(|v| v.to_str().ok())
            != Some(&format!("Bearer {key}"))
        {
            return Err(StatusCode::UNAUTHORIZED);
        }
    }
    Ok(l.metrics
        .0
        .lock()
        .unwrap()
        .iter()
        .map(|(k, v)| format!("atlas_{k} {v}\n"))
        .collect())
}
async fn cors(State(l): State<Lobby>, req: Request, next: Next) -> Response {
    let origin = req.headers().get("origin").cloned();
    if let Some(o) = &origin
        && !l.origin.iter().any(|s| s == o)
    {
        return StatusCode::FORBIDDEN.into_response();
    }
    let mut res = if req.method() == "OPTIONS" {
        StatusCode::NO_CONTENT.into_response()
    } else {
        next.run(req).await
    };
    let h = res.headers_mut();
    h.insert("cache-control", HeaderValue::from_static("no-store"));
    if let Some(o) = origin {
        h.insert("access-control-allow-origin", o);
        h.insert(
            "access-control-allow-headers",
            HeaderValue::from_static("content-type"),
        );
        h.insert(
            "access-control-allow-methods",
            HeaderValue::from_static("GET, POST"),
        );
    }
    res
}
impl Lobby {
    fn new(config: SessionConfig, demo: bool) -> Self {
        let origin = std::env::var("FORMICARIUM_ORIGINS")
            .unwrap_or_else(|_| {
                "http://127.0.0.1:8081,http://127.0.0.1:8082,http://localhost:8081".into()
            })
            .split(',')
            .map(|s| s.trim().to_owned())
            .collect();
        let metrics = Arc::<Metrics>::default();
        for key in [
            "players",
            "spectators",
            "accepted_total",
            "world_version",
            "evictions_total",
            "fanout_total",
            "commits_total",
            "commit_microseconds_total",
            "ticks_total",
            "tick_microseconds_total",
            "restarts_total",
            "checkpoints_total",
            "checkpoints_rejected_total",
            "committed_events_total",
            "rooms",
            "database_connections",
            "compactions_total",
            "compaction_failures_total",
            "journal_pruned_events_total",
            "restore_microseconds_total",
            "restored_events_total",
        ] {
            metrics.add(key, 0);
        }
        Self {
            rooms: Default::default(),
            db: None,
            config,
            metrics,
            demo,
            origin,
            slots: Arc::new(Semaphore::new(512)),
            rate: 100,
            frame: 16384,
            next: Arc::new(AtomicU64::new(1)),
            checkpoint_every: store::DEFAULT_CHECKPOINT_EVERY,
            journal_retain: Some(0),
            batching: Batching::default(),
        }
    }
    fn router(self) -> Router {
        Router::new()
            .route("/", get(index))
            .route("/health", get(health))
            .route("/ws", get(ws))
            .route("/rooms", get(rooms).post(create))
            .route("/invite", post(invite))
            .route("/join", post(join))
            .route("/revoke", post(revoke))
            .route("/metrics", get(metrics))
            .layer(DefaultBodyLimit::max(4096))
            .layer(middleware::from_fn_with_state(self.clone(), cors))
            .with_state(self)
    }
}
pub(super) fn local(session: SessionHandle, config: SessionConfig) -> Router {
    let l = Lobby::new(config, true);
    l.rooms.try_write().unwrap().insert(
        "default".into(),
        Room {
            session,
            store: None,
            access: Default::default(),
            generation: Default::default(),
        },
    );
    l.router()
}
/// Handle used on graceful shutdown to checkpoint every durable room.
pub struct Shutdown(Lobby);

impl Shutdown {
    /// Checkpoint every PostgreSQL-backed room. Returns the rooms that failed.
    pub async fn checkpoint_all(&self) -> Vec<String> {
        let sessions: Vec<_> = self
            .0
            .rooms
            .read()
            .await
            .iter()
            .filter(|(_, room)| room.store.is_some())
            .map(|(name, room)| (name.clone(), room.session.clone()))
            .collect();
        let mut failed = Vec::new();
        for (name, session) in sessions {
            let result = tokio::time::timeout(Duration::from_secs(5), session.checkpoint()).await;
            if !matches!(result, Ok(Ok(()))) {
                failed.push(name);
            }
        }
        failed
    }
}

pub async fn application(
    config: SessionConfig,
    demo: bool,
    url: Option<&str>,
) -> Result<Router, String> {
    Ok(durable_application(config, demo, url).await?.0)
}

pub async fn durable_application(
    config: SessionConfig,
    demo: bool,
    url: Option<&str>,
) -> Result<(Router, Shutdown), String> {
    config.validate()?;
    let mut l = Lobby::new(config.clone(), demo);
    for key in [
        "FORMICARIUM_FRAME_BYTES",
        "FORMICARIUM_RATE",
        "FORMICARIUM_CONNECTIONS",
        "FORMICARIUM_CHECKPOINT_EVERY",
        "FORMICARIUM_BATCH_MAX",
    ] {
        if let Ok(value) = std::env::var(key) {
            let n = value
                .parse::<usize>()
                .ok()
                .filter(|v| (1..=1048576).contains(v))
                .ok_or("invalid limit")?;
            match key {
                "FORMICARIUM_RATE" => l.rate = n as u32,
                "FORMICARIUM_CONNECTIONS" => l.slots = Arc::new(Semaphore::new(n)),
                "FORMICARIUM_CHECKPOINT_EVERY" => l.checkpoint_every = n as u64,
                "FORMICARIUM_BATCH_MAX" => l.batching.max_events = n,
                _ => l.frame = n,
            }
        }
    }
    if let Ok(value) = std::env::var("FORMICARIUM_JOURNAL_RETAIN") {
        l.journal_retain = if value == "all" {
            None
        } else {
            Some(
                value
                    .parse::<u64>()
                    .ok()
                    .filter(|v| *v <= 1 << 40)
                    .ok_or("invalid FORMICARIUM_JOURNAL_RETAIN")?,
            )
        };
    }
    if let Ok(value) = std::env::var("FORMICARIUM_BATCH_WAIT_MS") {
        let ms = value
            .parse::<u64>()
            .ok()
            .filter(|v| *v <= 1000)
            .ok_or("invalid FORMICARIUM_BATCH_WAIT_MS")?;
        l.batching.max_wait = Duration::from_millis(ms);
    }
    if let Some(url) = url {
        let schema = std::env::var("FORMICARIUM_DATABASE_SCHEMA").ok();
        let size = match std::env::var("FORMICARIUM_DATABASE_POOL") {
            Ok(value) => value
                .parse::<usize>()
                .ok()
                .filter(|v| (1..=64).contains(v))
                .ok_or("invalid FORMICARIUM_DATABASE_POOL")?,
            Err(_) => store::DEFAULT_POOL,
        };
        let (pool, runs) = store::open(url, schema.as_deref(), size, store::lock_wait()).await?;
        let pool = Arc::new(pool);
        l.metrics.add("restarts_total", runs);
        l.metrics.add("database_connections", pool.len() as u64);
        l.db = Some(pool.clone());
        let mut restored = Vec::new();
        for row in pool
            .primary()
            .query(
                "SELECT session_id FROM atlas_rooms ORDER BY session_id",
                &[],
            )
            .await
            .map_err(|_| "room listing failed")?
        {
            let room: String = row.get(0);
            let store = Store {
                db: pool.pick(),
                room: room.clone(),
                checkpoint_every: l.checkpoint_every,
                journal_retain: l.journal_retain,
                compacting: Default::default(),
            };
            let started = std::time::Instant::now();
            let room_state = store.restore(config.clone()).await?;
            l.metrics.add(
                "restore_microseconds_total",
                started.elapsed().as_micros() as u64,
            );
            l.metrics.add("restored_events_total", room_state.replayed);
            let mut state = room_state.state;
            state.metrics = l.metrics.clone();
            l.metrics
                .add("checkpoints_rejected_total", room_state.rejected);
            if room_state.needs_checkpoint {
                store.checkpoint(&state).await?;
                state.checkpoint_version = state.version;
                l.metrics.add("checkpoints_total", 1);
            }
            let access =
                serde_json::from_str(&room_state.access).map_err(|_| "invalid access state")?;
            restored.push((room, store, state, access));
        }
        for (room, store, state, access) in restored {
            let session = start(state, Some(store.clone()), l.batching)?;
            l.metrics.add("rooms", 1);
            l.rooms.write().await.insert(
                room,
                Room {
                    session,
                    store: Some(store),
                    access,
                    generation: Default::default(),
                },
            );
        }
    }
    if demo && !l.rooms.read().await.contains_key("default") {
        let _ = create(
            State(l.clone()),
            Json(Name {
                room: "default".into(),
            }),
        )
        .await
        .map_err(|_| "default room creation failed")?;
    }
    Ok((l.clone().router(), Shutdown(l)))
}
