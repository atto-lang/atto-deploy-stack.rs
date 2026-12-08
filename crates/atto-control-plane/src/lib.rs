//! Atto control-plane library. The runtime remains authoritative for actor state.

pub mod api;
pub mod auth;
pub mod ballot_allocator;
pub mod config;
pub mod durable_acceptor;
pub mod ledger;
pub mod phase_one;
pub mod quorum_acceptor;
pub mod quorum_admission;
pub mod quorum_rate;
pub mod quorum_wire;
pub mod quorum_stream;
pub mod runtime;
pub mod ui;

use std::sync::Arc;

use crate::ledger::OperationLedger;
use runtime::{HttpRuntimeClient, RuntimeRegistry};

#[derive(Clone)]
pub struct AppState {
    pub registry: Arc<RuntimeRegistry>,
    pub runtime: Arc<HttpRuntimeClient>,
    pub ledger: Arc<OperationLedger>,
}

impl AppState {
    pub fn new(
        registry: RuntimeRegistry,
        runtime: HttpRuntimeClient,
        ledger: OperationLedger,
    ) -> Self {
        Self {
            registry: Arc::new(registry),
            runtime: Arc::new(runtime),
            ledger: Arc::new(ledger),
        }
    }
}
