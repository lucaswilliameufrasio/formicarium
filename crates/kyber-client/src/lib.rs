//! A small Rust client for Kyber SQL live queries (`kyber.subscribe`, `kyber.next`,
//! `kyber.unsubscribe`).
//!
//! The client reads result bodies from a dedicated `kyber.next` connection, applies ordered
//! positional edits to an in-memory snapshot, verifies every result against Kyber's digest,
//! acknowledges applied sequences, and resubscribes on worker epoch changes and channel lease
//! loss without carrying rows across the reset.

mod client;
pub mod digest;
mod error;
mod state;

pub use client::{LiveClient, LiveSubscription};
pub use digest::{Digest, digest_rows, row_hash};
pub use error::{Error, Result};
pub use state::{Column, Delivery, Edit, Row, Snapshot, SubscriptionOptions};
