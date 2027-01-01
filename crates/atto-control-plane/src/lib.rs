//! Atto control-plane library. The runtime remains authoritative for actor state.

pub mod api;
pub mod auth;
pub mod ballot_allocator;
pub mod config;
pub mod durable_acceptor;
pub mod ledger;

pub mod phase_one;
pub mod quorum_acceptor;
pub mod signed_acceptor;
pub mod signed_decision;

pub mod kubernetes;

pub mod runtime;
pub mod runtime_inventory;
pub mod telemetry;
pub mod ui;

use std::sync::Arc;

use crate::ledger::OperationLedger;
use runtime::{HttpRuntimeClient, RuntimeRegistry};

#[derive(Clone)]
pub struct AppState {
    pub registry: Arc<RuntimeRegistry>,
    pub runtime: Arc<HttpRuntimeClient>,
    pub ledger: Arc<OperationLedger>,
    pub(crate) reconciliation_slots: Arc<tokio::sync::Semaphore>,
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
            reconciliation_slots: Arc::new(tokio::sync::Semaphore::new(16)),
        }
    }
}
