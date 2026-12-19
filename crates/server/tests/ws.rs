use std::collections::{HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use server::{
    ClientMessage, ClientRole, PlayerConfig, ServerMessage, SessionConfig, serve, spawn_session,
};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::time::{sleep, timeout};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;

async fn connect(addr: SocketAddr, query: &str) -> Ws {
    connect_async(format!("ws://{addr}/ws?{query}"))
        .await
        .unwrap_or_else(|error| panic!("connect {query}: {error}"))
        .0
}

async fn send_json(ws: &mut Ws, value: Value) {
    ws.send(Message::Text(value.to_string().into()))
        .await
        .unwrap();
}

async fn recv_json(ws: &mut Ws) -> Value {
    loop {
        let frame = timeout(Duration::from_secs(2), ws.next())
            .await
            .expect("timed out waiting for a server frame")
            .expect("websocket closed")
            .expect("websocket error");
        match frame {
            Message::Text(text) => return serde_json::from_str(text.as_str()).unwrap(),
            Message::Ping(_) | Message::Pong(_) => continue,
            Message::Close(_) => panic!("unexpected close frame"),
            Message::Binary(_) | Message::Frame(_) => panic!("unexpected binary frame"),
        }
    }
}

async fn recv_until_update(ws: &mut Ws, version: u64) -> (Vec<Value>, Value) {
    let mut seen = Vec::new();
    loop {
        let message = recv_json(ws).await;
        seen.push(message.clone());
        if message["type"] == "update" && message["version"] == version {
            return (seen, message);
        }
        assert!(
            seen.len() < 8,
            "did not receive update version {version}: {seen:?}"
        );
    }
}

fn owners(regions: &[Value]) -> HashMap<u32, Option<u32>> {
    regions
        .iter()
        .map(|region| {
            (
                region["id"].as_u64().unwrap() as u32,
                region["owner"].as_u64().map(|owner| owner as u32),
            )
        })
        .collect()
}

fn resources(regions: &[Value]) -> HashMap<u32, u64> {
    regions
        .iter()
        .map(|region| {
            (
                region["id"].as_u64().unwrap() as u32,
                region["resource"].as_u64().unwrap(),
            )
        })
        .collect()
}

fn neighbors(regions: &[Value]) -> HashMap<u32, Vec<u32>> {
    regions
        .iter()
        .map(|region| {
            (
                region["id"].as_u64().unwrap() as u32,
                region["neighbors"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|value| value.as_u64().unwrap() as u32)
                    .collect(),
            )
        })
        .collect()
}

fn claim_sequence(regions: &[Value], start: u32, count: usize) -> Vec<u32> {
    let neighbors = neighbors(regions);
    let mut visited = HashSet::new();
    let mut queue = VecDeque::new();
    let mut sequence = Vec::new();
    visited.insert(start);
    queue.push_back(start);
    while let Some(region) = queue.pop_front() {
        sequence.push(region);
        if sequence.len() == count {
            return sequence;
        }
        for next in neighbors.get(&region).into_iter().flatten() {
            if visited.insert(*next) {
                queue.push_back(*next);
            }
        }
    }
    sequence
}

async fn recv_channel(receiver: &mut mpsc::Receiver<ServerMessage>) -> ServerMessage {
    timeout(Duration::from_secs(2), receiver.recv())
        .await
        .expect("timed out reading actor channel")
        .expect("actor channel closed")
}

#[tokio::test]
async fn slow_reader_queue_is_bounded_and_reconnect_converges() {
    let config = SessionConfig {
        outbound_queue: 2,
        players: vec![
            PlayerConfig {
                id: 1,
                stockpile: 100_000,
            },
            PlayerConfig {
                id: 2,
                stockpile: 100_000,
            },
        ],
        ..SessionConfig::default()
    };
    let session = spawn_session(config).unwrap();

    let (player_tx, mut player_rx) = mpsc::channel(64);
    session
        .register(1, ClientRole::Player(1), player_tx)
        .await
        .unwrap();
    let player_snapshot = recv_channel(&mut player_rx).await;
    let ServerMessage::Snapshot { regions, .. } = player_snapshot else {
        panic!("expected snapshot");
    };
    let sequence = claim_sequence(&regions_json(&regions), 0, 8);
    assert_eq!(
        sequence.len(),
        8,
        "world must have enough connected regions"
    );

    let (fast_tx, mut fast_rx) = mpsc::channel(64);
    session
        .register(2, ClientRole::Spectator, fast_tx)
        .await
        .unwrap();
    assert!(matches!(
        recv_channel(&mut fast_rx).await,
        ServerMessage::Snapshot { .. }
    ));

    // This client never drains its two-slot queue after the initial snapshot.
    let (slow_tx, mut slow_rx) = mpsc::channel(2);
    session
        .register(3, ClientRole::Spectator, slow_tx)
        .await
        .unwrap();

    for (index, region) in sequence.iter().enumerate() {
        session
            .send_command(
                1,
                ClientMessage::Command {
                    id: Some(format!("claim-{index}")),
                    action: "claim".to_string(),
                    region: Some(*region),
                    to: None,
                    amount: None,
                    proposal_id: None,
                },
            )
            .await
            .unwrap();
    }
    let stats = session.stats().await.unwrap();
    assert_eq!(stats.version, 8);
    assert_eq!(stats.slow_evictions, 1, "slow reader must be evicted once");
    assert_eq!(stats.clients, 2, "player and fast spectator remain");

    let mut fast_updates = 0;
    while let Ok(message) = fast_rx.try_recv() {
        if matches!(message, ServerMessage::Update { .. }) {
            fast_updates += 1;
        }
    }
    assert_eq!(fast_updates, 8);

    let mut slow_messages = Vec::new();
    while let Ok(message) = slow_rx.try_recv() {
        slow_messages.push(message);
    }
    assert_eq!(
        slow_messages.len(),
        2,
        "slow queue holds at most its capacity"
    );
    assert!(matches!(slow_messages[0], ServerMessage::Snapshot { .. }));
    assert!(matches!(slow_messages[1], ServerMessage::Update { .. }));
    assert!(slow_rx.try_recv().is_err());

    let (reconnect_tx, mut reconnect_rx) = mpsc::channel(64);
    session
        .register(4, ClientRole::Spectator, reconnect_tx)
        .await
        .unwrap();
    let reconnect_snapshot = recv_channel(&mut reconnect_rx).await;
    let ServerMessage::Snapshot {
        version,
        regions: reconnect_regions,
        private,
        ..
    } = reconnect_snapshot
    else {
        panic!("expected reconnect snapshot");
    };
    assert_eq!(version, stats.version);
    assert!(private.is_none());
    assert_eq!(
        owners(&regions_json(&reconnect_regions)),
        owners(&regions_json(&regions))
            .into_keys()
            .map(|region| {
                (
                    region,
                    if sequence.contains(&region) {
                        Some(1)
                    } else {
                        None
                    },
                )
            })
            .collect::<HashMap<_, _>>()
    );
}

fn regions_json(regions: &[server::RegionView]) -> Vec<Value> {
    serde_json::to_value(regions)
        .unwrap()
        .as_array()
        .unwrap()
        .clone()
}

#[tokio::test]
async fn two_players_spectator_conflict_reconnect_and_authorization() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_task = tokio::spawn(async move {
        serve(listener, SessionConfig::default()).await.unwrap();
    });

    let mut player1 = connect(addr, "role=player&id=1").await;
    let mut player2 = connect(addr, "role=player&id=2").await;
    let mut spectator = connect(addr, "role=spectator").await;

    let snap1 = recv_json(&mut player1).await;
    let snap2 = recv_json(&mut player2).await;
    let snap_spec = recv_json(&mut spectator).await;
    assert_eq!(snap1["type"], "snapshot");
    assert_eq!(snap1["role"], json!({"kind": "player", "player": 1}));
    assert_eq!(snap2["role"], json!({"kind": "player", "player": 2}));
    assert_eq!(snap_spec["role"], json!({"kind": "spectator"}));
    assert_eq!(snap1["private"]["stockpile"], 5000);
    assert_eq!(snap2["private"]["stockpile"], 4500);
    assert!(snap_spec["private"].is_null());
    assert!(!snap_spec.to_string().contains("stockpile"));
    assert_eq!(snap1["version"], 0);

    let regions = snap1["regions"].as_array().unwrap().clone();
    let resource = resources(&regions);
    assert_eq!(regions.len(), 16);

    // First claim succeeds and broadcasts public ownership; only the actor sees its new stockpile.
    send_json(
        &mut player1,
        json!({"type": "command", "id": "p1-0", "action": "claim", "region": 0}),
    )
    .await;
    let up1 = recv_json(&mut player1).await;
    let up2 = recv_json(&mut player2).await;
    let ups = recv_json(&mut spectator).await;
    for update in [&up1, &up2, &ups] {
        assert_eq!(update["type"], "update");
        assert_eq!(update["version"], 1);
        assert_eq!(
            update["event"],
            json!({"kind": "claim", "player": 1, "region": 0, "owner": 1})
        );
    }
    assert_eq!(
        up1["private"]["stockpile"].as_i64().unwrap(),
        5000 - resource[&0] as i64
    );
    assert!(up2["private"].is_null());
    assert!(ups["private"].is_null());
    assert!(!up2.to_string().contains("stockpile"));
    assert!(!ups.to_string().contains("stockpile"));

    // Conflict: player 2 cannot take region 0; no update is broadcast.
    send_json(
        &mut player2,
        json!({"type": "command", "id": "p2-conflict", "action": "claim", "region": 0}),
    )
    .await;
    let conflict = recv_json(&mut player2).await;
    assert_eq!(conflict["type"], "error");
    assert_eq!(conflict["code"], "conflict");
    assert_eq!(conflict["request_id"], "p2-conflict");
    assert!(
        timeout(Duration::from_millis(200), player1.next())
            .await
            .is_err(),
        "rejected command must not broadcast"
    );

    // Spectators and unsupported actions are rejected.
    send_json(
        &mut spectator,
        json!({"type": "command", "id": "s-1", "action": "claim", "region": 2}),
    )
    .await;
    let forbidden = recv_json(&mut spectator).await;
    assert_eq!(forbidden["code"], "forbidden");
    send_json(
        &mut player1,
        json!({"type": "command", "id": "bad-action", "action": "burn", "region": 2}),
    )
    .await;
    let bad_action = recv_json(&mut player1).await;
    assert_eq!(bad_action["code"], "unsupported_action");
    send_json(
        &mut player1,
        json!({"type": "command", "id": "bad-region", "action": "claim", "region": 999}),
    )
    .await;
    let bad_region = recv_json(&mut player1).await;
    assert_eq!(bad_region["code"], "invalid_region");

    // Concurrent conflicting claims on a region adjacent to player 1's territory:
    // one winner, one conflict.
    let contest = neighbors(&regions)[&0][0];
    tokio::join!(
        send_json(
            &mut player1,
            json!({"type": "command", "id": "p1-1", "action": "claim", "region": contest}),
        ),
        send_json(
            &mut player2,
            json!({"type": "command", "id": "p2-1", "action": "claim", "region": contest}),
        )
    );
    let (p1_seen, update1) = recv_until_update(&mut player1, 2).await;
    let (p2_seen, update2) = recv_until_update(&mut player2, 2).await;
    let (_, update_spec) = recv_until_update(&mut spectator, 2).await;
    assert_eq!(update1["event"], update2["event"]);
    assert_eq!(update2["event"], update_spec["event"]);
    assert_eq!(update1["version"], 2);
    assert_eq!(update2["version"], 2);
    assert_eq!(update_spec["version"], 2);
    assert_eq!(update1["event"]["region"], contest);
    let winner = update1["event"]["player"].as_u64().unwrap() as u32;
    assert!(winner == 1 || winner == 2);
    assert_eq!(update1["event"]["owner"].as_u64().unwrap() as u32, winner);
    assert!(update_spec["private"].is_null());
    if winner == 1 {
        assert!(update1["private"]["stockpile"].is_number());
        assert!(update2["private"].is_null());
    } else {
        assert!(update2["private"]["stockpile"].is_number());
        assert!(update1["private"].is_null());
    }
    let loser = if winner == 1 { 2 } else { 1 };
    let loser_error = if loser == 1 {
        assert!(
            p1_seen.iter().all(|message| message["type"] != "error"),
            "winner={winner} p1_seen={p1_seen:?} p2_seen={p2_seen:?}"
        );
        recv_json(&mut player1).await
    } else {
        assert!(
            p2_seen.iter().all(|message| message["type"] != "error"),
            "winner={winner} p1_seen={p1_seen:?} p2_seen={p2_seen:?}"
        );
        recv_json(&mut player2).await
    };
    assert_eq!(loser_error["type"], "error");
    assert_eq!(loser_error["code"], "conflict");

    // Disconnect player 2; player 1 claims another adjacent region; reconnect must resync.
    player2.close(None).await.unwrap();
    drop(player2);
    sleep(Duration::from_millis(60)).await;

    let mut fresh_spec = connect(addr, "role=spectator").await;
    let fresh_before = recv_json(&mut fresh_spec).await;
    assert_eq!(fresh_before["version"], 2);
    let current_regions = fresh_before["regions"].as_array().unwrap().clone();
    let current_owners = owners(&current_regions);
    let current_neighbors = neighbors(&current_regions);
    let p1_owned: HashSet<u32> = current_owners
        .iter()
        .filter_map(|(region, owner)| (*owner == Some(1)).then_some(*region))
        .collect();
    let target = current_owners
        .iter()
        .filter(|(_, owner)| owner.is_none())
        .find_map(|(region, _)| {
            current_neighbors
                .get(region)
                .into_iter()
                .flatten()
                .any(|neighbor| p1_owned.contains(neighbor))
                .then_some(*region)
        })
        .expect("player 1 should have an unowned adjacent region");

    send_json(
        &mut player1,
        json!({"type": "command", "id": "p1-next", "action": "claim", "region": target}),
    )
    .await;
    let up1_next = recv_json(&mut player1).await;
    assert_eq!(up1_next["version"], 3);
    assert_eq!(up1_next["event"]["region"], target);
    let spec_next = recv_json(&mut spectator).await;
    assert_eq!(spec_next["version"], 3);
    let _fresh_next = recv_json(&mut fresh_spec).await;

    let mut player2_reconnected = connect(addr, "role=player&id=2").await;
    let reconnect = recv_json(&mut player2_reconnected).await;
    assert_eq!(reconnect["type"], "snapshot");
    assert_eq!(reconnect["version"], 3);
    assert_eq!(reconnect["role"], json!({"kind": "player", "player": 2}));
    assert_eq!(
        owners(reconnect["regions"].as_array().unwrap()),
        owners(&current_regions)
            .into_iter()
            .map(|(region, owner)| { (region, if region == target { Some(1) } else { owner },) })
            .collect::<HashMap<_, _>>()
    );
    let expected_p2_stockpile = if winner == 2 {
        4500 - resource[&contest] as i64
    } else {
        4500
    };
    assert_eq!(reconnect["private"]["stockpile"], expected_p2_stockpile);

    let mut final_spec = connect(addr, "role=spectator").await;
    let final_snapshot = recv_json(&mut final_spec).await;
    assert_eq!(final_snapshot["version"], reconnect["version"]);
    assert_eq!(final_snapshot["regions"], reconnect["regions"]);
    assert!(final_snapshot["private"].is_null());

    assert!(
        connect_async(format!("ws://{addr}/ws?role=player&id=99"))
            .await
            .is_err(),
        "unknown player must be rejected before the websocket upgrade"
    );

    server_task.abort();
    let _ = server_task.await;
}

/// A pipelined burst is committed as large batches and each batch is broadcast
/// at once. Fast clients must receive every update instead of being evicted
/// as slow readers because one batch exceeds `outbound_queue`.
#[tokio::test]
async fn batched_burst_reaches_fast_clients_without_eviction() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server_task = tokio::spawn(async move {
        serve(listener, SessionConfig::default()).await.unwrap();
    });
    let mut p1 = connect(addr, "role=player&id=1").await;
    let mut p2 = connect(addr, "role=player&id=2").await;
    assert_eq!(recv_json(&mut p1).await["type"], "snapshot");
    assert_eq!(recv_json(&mut p2).await["type"], "snapshot");
    let burst = 40;
    for _ in 0..burst {
        send_json(
            &mut p1,
            json!({"type": "command", "action": "propose_transfer", "to": 2, "amount": 1}),
        )
        .await;
    }
    for ws in [&mut p1, &mut p2] {
        for version in 1..=burst {
            let message = recv_json(ws).await;
            assert_eq!(message["type"], "update", "{message}");
            assert_eq!(message["version"], version);
        }
    }
    server_task.abort();
}
