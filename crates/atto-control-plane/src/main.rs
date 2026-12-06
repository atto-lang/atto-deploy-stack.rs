use std::{net::SocketAddr, sync::Arc};

use atto_control_plane::{
    AppState,
    api,
    config::Config,
    runtime::HttpRuntimeClient,
};
use tokio::net::TcpListener;
use tracing::info;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let config = Config::from_env()?;
    let bind_addr: SocketAddr = config.bind_addr;
    let token: Arc<str> = Arc::from(config.operator_token);
    let state = AppState::new(
        config.runtime_registry,
        HttpRuntimeClient::new(config.request_timeout)?,
        config.operation_ledger,
    );
    let app = api::router(state, token);

    let listener = TcpListener::bind(bind_addr).await?;
    info!(%bind_addr, "Atto control plane listening");
    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut signal) = tokio::signal::unix::signal(
            tokio::signal::unix::SignalKind::terminate(),
        ) {
            signal.recv().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}
