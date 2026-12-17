//! Compare five synchronization strategies under one deterministic, versioned trace.

mod broker;
mod db;
mod mailbox;
mod metrics;
mod state;
mod strategies;
mod trace;

pub use state::{ObservedState, VIEWERS};
pub use strategies::{ScenarioConfig, run_scenario};
pub use trace::{QueryKind, ScenarioKind, TRACE_VERSION, Trace, TraceStep, generate_trace};

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
