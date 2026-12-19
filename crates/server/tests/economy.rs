use server::{ClientRole, Event, ServerMessage, spawn_session};
use tokio::sync::mpsc;

#[tokio::test]
async fn tick_is_public_but_realm_balances_are_private() {
    let session = spawn_session(Default::default()).unwrap();
    let mut readers = Vec::new();
    for (i, role) in [
        ClientRole::Player(1),
        ClientRole::Player(2),
        ClientRole::Spectator,
    ]
    .into_iter()
    .enumerate()
    {
        let (tx, mut rx) = mpsc::channel(8);
        session.register(i as u64, role, tx).await.unwrap();
        rx.recv().await.unwrap();
        readers.push(rx);
    }
    session.economy_tick().await.unwrap();
    let audit = session.audit().await.unwrap();
    assert_eq!((audit.tick, audit.version), (1, 1));
    for (i, mut rx) in readers.into_iter().enumerate() {
        let Some(ServerMessage::Update {
            event: Event::Tick { tick: 1 },
            private,
            ..
        }) = rx.recv().await
        else {
            panic!("missing tick")
        };
        assert_eq!(
            private.map(|v| v.economy),
            audit.economy.get(&(i as u32 + 1)).cloned()
        );
    }
}
