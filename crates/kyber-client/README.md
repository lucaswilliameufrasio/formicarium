# kyber-client

A small async Rust client for Kyber SQL live queries using `tokio-postgres`. It implements
the SQL protocol functions `kyber.subscribe`, `kyber.next`, and `kyber.unsubscribe`
against Kyber 0.1.1 and PostgreSQL 19.

## Usage

```rust
use kyber_client::{LiveClient, SubscriptionOptions};

let client = LiveClient::connect("postgres://postgres:local-demo@127.0.0.1:55481/lab").await?;
let mut subscription = client
    .subscribe_with(
        "select id, value from items where owner = $1 order by id",
        vec![Some("ada".to_string())],
        SubscriptionOptions::new().key_columns(["id"]),
    )
    .await?;

let initial = subscription.initial_snapshot();
println!("{} rows, {} columns", initial.rows.len(), initial.columns.len());
let keyed = initial.keyed()?; // rows keyed by the configured key columns

while let Some(delivery) = subscription.next().await {
    let delivery = delivery?;
    // `delivery.snapshot` is the current state. `delivery.edits` are the ordered
    // positional edits that produced it; `delivery.resynced` means the snapshot was
    // rebuilt from a new whole result and must replace older state.
    for edit in &delivery.edits {
        println!("{edit:?}");
    }
}

subscription.unsubscribe().await?;
client.close().await?;
```

Parameters are Postgres text-syntax values (`Vec<Option<String>>`), not binary bindings. A row
value is always `Some(String)` or `None`; the client does not decode custom PostgreSQL types.

## Behavior

- **Connections and channel.** Each `LiveClient` opens two `tokio-postgres` connections: one for
  `kyber.subscribe` / `kyber.unsubscribe`, and one dedicated connection that loops on `kyber.next`
  with a 500 ms wait. All subscriptions share one randomly chosen 63-bit channel.
- **Session settings.** On connect the client reads `TimeZone` and `DateStyle` from the server and
  sends them with `kyber.deliver_together = off`. `SubscriptionOptions::setting` appends
  higher-precedence settings; `SubscriptionOptions::as_role` passes `quote_ident(role)::regrole`.
- **Snapshots and ordered edits.** Whole results replace the snapshot. Edit bodies are applied in
  wire order (`r` remove, `a` add, `m` move), with each index relative to the rows after the
  preceding edit. `Snapshot` keeps columns and ordered rows, supports lookup by column name, and
  can return rows keyed by one or more key columns.
- **Digest.** Every whole result and edit result is checked against Kyber's digest:
  `<count>:<xor>:<first>:<last>` using FNV-1a 64 over each value's UTF-8 length (little-endian
  four bytes) and UTF-8 bytes, with `0xffffffff` marking NULL. A mismatch, delivery-number gap,
  or out-of-range edit triggers unsubscribe plus resubscribe and a whole resync. Three
  consecutive whole-result digest mismatches terminate the query.
- **Acknowledgement.** The highest applied `seq` is passed as `after` on the next `kyber.next`
  call. Duplicate sequences are ignored; channel notices (`sub = 0`) are handled even when they
  carry `seq = 0`.
- **Epoch and lease loss.** An epoch notice resets `after = 0`, clears the lease counter and all
  subscription state, and resubscribes every query. A newer lease in an `expired` notice, in a
  subscribe reply, or an older epoch/lease in a subscribe reply drops the affected subscription
  identifiers and resubscribes without mixing old rows into new snapshots. After a reset, the next
  whole result is delivered with `resynced = true`.
- **Unsubscribe.** `LiveSubscription::unsubscribe` waits until `kyber.unsubscribe` completes;
  dropping a subscription schedules a best-effort unsubscribe. `LiveClient::close` unsubscribes
  every active query and stops both worker tasks.
- **Queue bound.** Each subscription has a bounded 1024-delivery queue. If the consumer falls
  behind and the queue is full, the client unsubscribes and closes that stream rather than
  blocking the reader or growing memory without bound.

## Limits

- Only the SQL subscription path is implemented. Read-ahead pipelining, `sync()`, `awaitTxId()`,
  worker proofs (`sub = -1`), and publication-level buffering of `continues` are not implemented.
- Alias bodies (`sub = -2`) are not copied. The affected subscription is repaired by resubscribe
  so its state cannot silently diverge.
- `kyber.subscribe` retries SQLSTATE `53200` for up to 10 seconds. The reader reconnects after
  transport errors; the control connection retries a transport error once. Failures that are not
  transport or queue-capacity errors terminate the affected subscriptions.
- No TLS (`NoTls` only), no connection pooling, no query sharing across clients, and no
  decoding of enum/domain/composite values beyond their Postgres text output.
- The control connection issues subscribe/unsubscribe calls sequentially through one manager task.
  A slow server call delays processing of already queued reader rows until it returns.

## Testing

Unit tests cover digest vectors, keyed snapshots, ordered edits, acknowledgement, repair, epoch
changes, lease loss, and unsubscribe-independent state transitions:

```sh
mise x -- cargo test -p kyber-client --locked
mise x -- cargo clippy -p kyber-client --all-targets --locked -- -D warnings
```

The PostgreSQL integration test is opt-in and uses the probe's local demo URL by default. It
creates and drops one uniquely named table, makes small writes, and compares snapshots with
`SELECT`; it never restarts or reconfigures PostgreSQL.

```sh
KYBER_INTEGRATION=1 mise x -- cargo test -p kyber-client --test pg19 --locked -- --nocapture
```

Set `KYBER_TEST_DATABASE_URL` to override the default demo URL.

### Worker recovery (isolated database only)

The separate ignored test terminates the Kyber worker, checks the replacement
snapshot and compares the next incremental update to a fresh `SELECT`. It uses
only loopback port 55484, ignoring environment URLs. From the repository root,
with that port free, start a disposable instance:

```sh
docker compose build db
docker compose run --rm -d --name fm-recovery -p 127.0.0.1:55484:5432 db
docker exec fm-recovery psql -U postgres -d lab -c 'select kyber.version()'
```

After the version check returns `0.1.1`, run the test and stop the instance:

```sh
mise x -- cargo test --locked -p kyber-client --test pg19 worker_restart_restores_live_updates -- --ignored --exact
docker stop fm-recovery
```

Lease expiry is covered by simulated protocol messages in the unit suite.
