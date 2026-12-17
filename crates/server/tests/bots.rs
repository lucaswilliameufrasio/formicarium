use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use server::{
    ClientMessage, ClientRole, PlayerConfig, ServerMessage, SessionAudit, SessionConfig,
    SessionHandle, spawn_session,
};
use tokio::sync::mpsc;
use tokio::time::{sleep, timeout};

fn command(
    id: &str,
    action: &str,
    region: Option<u32>,
    to: Option<u32>,
    amount: Option<i64>,
    proposal_id: Option<u64>,
) -> ClientMessage {
    ClientMessage::Command {
        id: Some(id.to_string()),
        action: action.to_string(),
        region,
        to,
        amount,
        proposal_id,
    }
}

async fn recv_message(receiver: &mut mpsc::Receiver<ServerMessage>) -> ServerMessage {
    timeout(Duration::from_secs(2), receiver.recv())
        .await
        .expect("timed out waiting for actor message")
        .expect("actor channel closed")
}

async fn recv_error(receiver: &mut mpsc::Receiver<ServerMessage>) -> String {
    loop {
        if let ServerMessage::Error { code, .. } = recv_message(receiver).await {
            return code;
        }
    }
}

async fn register_player(
    session: &SessionHandle,
    client_id: u64,
    player: u32,
) -> mpsc::Receiver<ServerMessage> {
    let (tx, mut rx) = mpsc::channel(512);
    session
        .register(client_id, ClientRole::Player(player), tx)
        .await
        .unwrap();
    assert!(matches!(
        recv_message(&mut rx).await,
        ServerMessage::Snapshot { .. }
    ));
    rx
}

async fn send(session: &SessionHandle, client_id: u64, message: ClientMessage) {
    session.send_command(client_id, message).await.unwrap();
    let _ = session.audit().await.unwrap();
}

#[tokio::test]
async fn proposals_validate_and_transfer_atomically() {
    let session = spawn_session(SessionConfig::default()).unwrap();
    let mut player1_rx = register_player(&session, 1, 1).await;
    let mut player2_rx = register_player(&session, 2, 2).await;

    send(
        &session,
        1,
        command(
            "propose",
            "propose_transfer",
            None,
            Some(2),
            Some(100),
            None,
        ),
    )
    .await;
    let created = recv_message(&mut player1_rx).await;
    assert!(matches!(
        recv_message(&mut player2_rx).await,
        ServerMessage::Update { .. }
    ));
    let ServerMessage::Update { version, event, .. } = created else {
        panic!("expected proposal update");
    };
    assert_eq!(version, 1);
    assert_eq!(
        serde_json::to_value(&event).unwrap(),
        serde_json::json!({
            "kind": "proposal_created",
            "proposal_id": 1,
            "from": 1,
            "to": 2,
            "amount": 100
        })
    );

    // Only the recipient may accept; a rejected attempt leaves both balances untouched.
    send(
        &session,
        1,
        command("wrong-actor", "accept_proposal", None, None, None, Some(1)),
    )
    .await;
    assert_eq!(recv_error(&mut player1_rx).await, "forbidden");
    let audit = session.audit().await.unwrap();
    assert_eq!(audit.stockpiles[&1], 5000);
    assert_eq!(audit.stockpiles[&2], 4500);
    assert_eq!(audit.proposals.len(), 1);

    // Accepting transfers both sides in one actor step and removes the proposal.
    send(
        &session,
        2,
        command("accept", "accept_proposal", None, None, None, Some(1)),
    )
    .await;
    let update2 = recv_message(&mut player2_rx).await;
    let ServerMessage::Update {
        version: accepted_version,
        event: accepted_event,
        private: accepted_private,
        ..
    } = update2
    else {
        panic!("expected transfer update");
    };
    assert_eq!(accepted_version, 2);
    assert_eq!(
        serde_json::to_value(&accepted_event).unwrap(),
        serde_json::json!({
            "kind": "transfer",
            "proposal_id": 1,
            "from": 1,
            "to": 2,
            "amount": 100
        })
    );
    assert_eq!(
        accepted_private,
        Some(server::PrivateView { stockpile: 4600 })
    );
    let audit = session.audit().await.unwrap();
    assert_eq!(audit.stockpiles[&1], 4900);
    assert_eq!(audit.stockpiles[&2], 4600);
    assert_eq!(audit.stockpiles.values().sum::<i64>(), 9500);
    assert!(audit.proposals.is_empty());

    // Replaying the same accept fails and cannot transfer again.
    send(
        &session,
        2,
        command("again", "accept_proposal", None, None, None, Some(1)),
    )
    .await;
    assert_eq!(recv_error(&mut player2_rx).await, "unknown_proposal");

    // Proposing more than the current stockpile is rejected before any state change.
    let before = session.audit().await.unwrap();
    send(
        &session,
        1,
        command(
            "too-much",
            "propose_transfer",
            None,
            Some(2),
            Some(6000),
            None,
        ),
    )
    .await;
    assert_eq!(recv_error(&mut player1_rx).await, "insufficient_resources");
    assert_eq!(session.audit().await.unwrap(), before);

    // A recipient can reject a pending proposal without moving resources.
    send(
        &session,
        1,
        command("second", "propose_transfer", None, Some(2), Some(50), None),
    )
    .await;
    let _ = recv_message(&mut player1_rx).await;
    let _ = recv_message(&mut player2_rx).await;
    send(
        &session,
        2,
        command("reject", "reject_proposal", None, None, None, Some(2)),
    )
    .await;
    let rejected = recv_message(&mut player2_rx).await;
    let ServerMessage::Update { event, .. } = rejected else {
        panic!("expected rejection update");
    };
    assert_eq!(
        serde_json::to_value(&event).unwrap(),
        serde_json::json!({
            "kind": "proposal_rejected",
            "proposal_id": 2,
            "from": 1,
            "to": 2
        })
    );
    let after = session.audit().await.unwrap();
    assert_eq!(after.stockpiles, audit.stockpiles);
    assert!(after.proposals.is_empty());
}

#[tokio::test]
async fn bots_act_while_humans_are_offline() {
    let config = SessionConfig {
        bots: vec![
            PlayerConfig {
                id: 3,
                stockpile: 3000,
            },
            PlayerConfig {
                id: 4,
                stockpile: 3500,
            },
        ],
        bot_interval_ms: Some(15),
        ..SessionConfig::default()
    };
    let session = spawn_session(config).unwrap();

    // No human or spectator connection is registered while bots take turns.
    let deadline = Instant::now() + Duration::from_secs(2);
    let mut audit = session.audit().await.unwrap();
    while audit.version < 2 && Instant::now() < deadline {
        sleep(Duration::from_millis(15)).await;
        audit = session.audit().await.unwrap();
    }
    assert!(
        audit.version >= 2,
        "bots should advance without clients: {audit:?}"
    );
    assert!(
        audit
            .owners
            .iter()
            .any(|owner| *owner == Some(3) || *owner == Some(4)),
        "bot-owned territory expected: {:?}",
        audit.owners
    );

    let (tx, mut rx) = mpsc::channel(64);
    session
        .register(100, ClientRole::Spectator, tx)
        .await
        .unwrap();
    let ServerMessage::Snapshot {
        version,
        regions,
        private,
        ..
    } = recv_message(&mut rx).await
    else {
        panic!("expected snapshot");
    };
    assert!(version >= 2);
    assert!(private.is_none());
    assert!(
        regions
            .iter()
            .any(|region| matches!(region.owner, Some(3 | 4)))
    );
}

#[derive(Clone, Debug)]
enum Step {
    Command {
        client_id: u64,
        message: ClientMessage,
    },
    BotTick,
}

async fn replay_steps(session: &SessionHandle, steps: &[Step]) {
    for step in steps {
        match step {
            Step::Command { client_id, message } => {
                send(session, *client_id, message.clone()).await
            }
            Step::BotTick => session.bot_tick().await.unwrap(),
        }
    }
}

fn assert_invariants(audit: &SessionAudit, resources: &[u64], initial_total: i64) {
    assert!(audit.stockpiles.values().all(|stockpile| *stockpile >= 0));
    assert!(
        audit
            .owners
            .iter()
            .flatten()
            .all(|owner| audit.stockpiles.contains_key(owner))
    );
    let owned_resources: i64 = audit
        .owners
        .iter()
        .enumerate()
        .filter_map(|(region, owner)| owner.map(|_| resources[region] as i64))
        .sum();
    assert_eq!(
        audit.stockpiles.values().sum::<i64>() + owned_resources,
        initial_total,
        "claims sink resources and transfers conserve the remaining stockpile"
    );
}

#[tokio::test]
async fn mixed_session_replays_to_identical_ownership_and_balances() {
    let config = SessionConfig {
        bots: vec![
            PlayerConfig {
                id: 3,
                stockpile: 3000,
            },
            PlayerConfig {
                id: 4,
                stockpile: 3500,
            },
        ],
        bot_interval_ms: None,
        ..SessionConfig::default()
    };
    let initial_total: i64 = config
        .players
        .iter()
        .chain(config.bots.iter())
        .map(|player| player.stockpile)
        .sum();

    let session = spawn_session(config.clone()).unwrap();
    let _player1_rx = register_player(&session, 1, 1).await;
    let _player2_rx = register_player(&session, 2, 2).await;
    let (spectator_tx, mut spectator_rx) = mpsc::channel(512);
    session
        .register(9, ClientRole::Spectator, spectator_tx)
        .await
        .unwrap();
    let ServerMessage::Snapshot { regions, .. } = recv_message(&mut spectator_rx).await else {
        panic!("expected spectator snapshot");
    };
    let resources: Vec<u64> = regions.iter().map(|region| region.resource).collect();
    let neighbors: BTreeMap<u32, Vec<u32>> = regions
        .iter()
        .map(|region| (region.id, region.neighbors.clone()))
        .collect();

    async fn apply(session: &SessionHandle, steps: &mut Vec<Step>, step: Step) {
        replay_steps(session, std::slice::from_ref(&step)).await;
        steps.push(step);
    }

    let mut steps = Vec::new();
    apply(
        &session,
        &mut steps,
        Step::Command {
            client_id: 1,
            message: command("human-claim-0", "claim", Some(0), None, None, None),
        },
    )
    .await;
    let after_first = session.audit().await.unwrap();
    assert_eq!(after_first.owners[0], Some(1));

    apply(&session, &mut steps, Step::BotTick).await;
    apply(&session, &mut steps, Step::BotTick).await;
    let after_bots = session.audit().await.unwrap();
    assert!(after_bots.version >= 3);
    assert!(
        after_bots
            .owners
            .iter()
            .any(|owner| matches!(owner, Some(3 | 4)))
    );

    // Human 1 proposes a transfer to human 2; bots act while human 2 is still offline.
    apply(
        &session,
        &mut steps,
        Step::Command {
            client_id: 1,
            message: command(
                "offer-to-human2",
                "propose_transfer",
                None,
                Some(2),
                Some(100),
                None,
            ),
        },
    )
    .await;
    let after_offer = session.audit().await.unwrap();
    let proposal = after_offer
        .proposals
        .iter()
        .find(|proposal| proposal.from == 1 && proposal.to == 2 && proposal.amount == 100)
        .cloned()
        .expect("transfer proposal to human 2");
    apply(&session, &mut steps, Step::BotTick).await;

    // Human 2 accepts atomically; then human 1 expands to an unowned adjacent region.
    apply(
        &session,
        &mut steps,
        Step::Command {
            client_id: 2,
            message: command(
                "accept-human2",
                "accept_proposal",
                None,
                None,
                None,
                Some(proposal.id),
            ),
        },
    )
    .await;
    let after_transfer = session.audit().await.unwrap();
    assert_eq!(
        after_transfer.stockpiles[&1],
        after_offer.stockpiles[&1] - 100
    );
    assert_eq!(
        after_transfer.stockpiles[&2],
        after_offer.stockpiles[&2] + 100
    );
    assert!(
        after_transfer
            .proposals
            .iter()
            .all(|item| item.id != proposal.id)
    );

    let player1_owned: Vec<u32> = after_transfer
        .owners
        .iter()
        .enumerate()
        .filter_map(|(region, owner)| (*owner == Some(1)).then_some(region as u32))
        .collect();
    let expansion = after_transfer
        .owners
        .iter()
        .enumerate()
        .filter_map(|(region, owner)| owner.is_none().then_some(region as u32))
        .find(|region| {
            neighbors
                .get(region)
                .into_iter()
                .flatten()
                .any(|neighbor| player1_owned.contains(neighbor))
        })
        .expect("human 1 should have an unowned adjacent region");
    apply(
        &session,
        &mut steps,
        Step::Command {
            client_id: 1,
            message: command("human-expand", "claim", Some(expansion), None, None, None),
        },
    )
    .await;

    // A rejected proposal must not change balances.
    apply(
        &session,
        &mut steps,
        Step::Command {
            client_id: 2,
            message: command(
                "offer-reject",
                "propose_transfer",
                None,
                Some(1),
                Some(25),
                None,
            ),
        },
    )
    .await;
    let after_second_offer = session.audit().await.unwrap();
    let second = after_second_offer
        .proposals
        .iter()
        .find(|proposal| proposal.from == 2 && proposal.to == 1 && proposal.amount == 25)
        .cloned()
        .expect("second proposal");
    apply(
        &session,
        &mut steps,
        Step::Command {
            client_id: 1,
            message: command(
                "reject-second",
                "reject_proposal",
                None,
                None,
                None,
                Some(second.id),
            ),
        },
    )
    .await;
    let after_reject = session.audit().await.unwrap();
    assert_eq!(after_reject.stockpiles, after_second_offer.stockpiles);
    assert!(
        after_reject
            .proposals
            .iter()
            .all(|item| item.id != second.id)
    );

    apply(&session, &mut steps, Step::BotTick).await;
    apply(&session, &mut steps, Step::BotTick).await;
    let final_audit = session.audit().await.unwrap();
    assert_invariants(&final_audit, &resources, initial_total);

    // Replay the same mixed script from a fresh session; ownership and balances must match.
    let replay = spawn_session(config).unwrap();
    let _replay_p1_rx = register_player(&replay, 1, 1).await;
    let _replay_p2_rx = register_player(&replay, 2, 2).await;
    let (replay_spectator_tx, mut replay_spectator_rx) = mpsc::channel(512);
    replay
        .register(9, ClientRole::Spectator, replay_spectator_tx)
        .await
        .unwrap();
    assert!(matches!(
        recv_message(&mut replay_spectator_rx).await,
        ServerMessage::Snapshot { .. }
    ));
    replay_steps(&replay, &steps).await;
    let replay_audit = replay.audit().await.unwrap();
    assert_eq!(replay_audit, final_audit);
    assert_invariants(&replay_audit, &resources, initial_total);
}
