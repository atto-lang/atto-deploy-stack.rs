//! Atto control-plane library. The runtime remains authoritative for actor state.

pub mod api;
pub mod auth;
pub mod config;
pub mod ledger;
pub mod runtime;
pub mod ui;

use std::sync::Arc;

use runtime::{HttpRuntimeClient, RuntimeRegistry};

#[derive(Clone)]
pub struct AppState {
    pub registry: Arc<RuntimeRegistry>,
    pub runtime: Arc<HttpRuntimeClient>,
}

impl AppState {
    pub fn new(registry: RuntimeRegistry, runtime: HttpRuntimeClient) -> Self {
        Self {
            registry: Arc::new(registry),
            runtime: Arc::new(runtime),
        }
    }
}
