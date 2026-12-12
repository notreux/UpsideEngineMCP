use axum::routing::{get, post};
use clap::Parser;
use color_eyre::eyre::Result;
use rbx_studio_server::*;
use rmcp::ServiceExt;
use std::io;
use std::net::Ipv4Addr;
use std::sync::Arc;
use tokio::sync::{watch, Mutex};
use tracing_subscriber::{self, EnvFilter};
mod error;
mod install;
mod rbx_studio_server;

/// MCP server of the Upside Engine plugin for Roblox Studio.
/// Run without arguments to add it to Claude Desktop and Cursor
#[derive(Parser)]
#[command(version, about, long_about = None)]
struct Args {
    /// Run as MCP server on stdio
    #[arg(short, long)]
    stdio: bool,
}

#[tokio::main]
async fn main() -> Result<()> {
    color_eyre::install()?;
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .with_writer(io::stderr)
        .with_target(false)
        .with_thread_ids(true)
        .init();

    let args = Args::parse();
    if !args.stdio {
        return install::install().await;
    }

    tracing::debug!("Debug MCP tracing enabled");

    let server_state = Arc::new(Mutex::new(AppState::new()));

    let closing = server_state.lock().await.closing();
    let server_handle = tokio::spawn(talk_to_studio(Arc::clone(&server_state), closing));

    let service = RBXStudioServer::new(Arc::clone(&server_state))
        .serve(rmcp::transport::stdio())
        .await
        .inspect_err(|e| {
            tracing::error!("serving error: {:?}", e);
        })?;
    service.waiting().await?;

    server_state.lock().await.close();
    tracing::info!("Waiting for web server to gracefully shutdown");
    server_handle.await.ok();
    tracing::info!("Bye!");
    Ok(())
}

/// Holds the port that the plugin asks at, or sends the requests to the instance that holds it: each
/// MCP client that is open runs one of these. When the one that holds the port goes away, another
/// takes its place, so that Studio always has somebody to ask.
async fn talk_to_studio(state: PackedState, close: watch::Receiver<bool>) {
    loop {
        if *close.borrow() {
            return;
        }

        let listener =
            tokio::net::TcpListener::bind((Ipv4Addr::new(127, 0, 0, 1), STUDIO_PLUGIN_PORT)).await;

        let Ok(listener) = listener else {
            let was_relay = {
                let mut state = state.lock().await;
                let was_relay = state.is_relay();
                state.set_relay(true);
                was_relay
            };
            if !was_relay {
                tracing::info!("This MCP instance will use proxy since port is busy");
            }
            match dud_proxy_loop(Arc::clone(&state), close.clone()).await {
                RelayEnd::Closed => return,
                RelayEnd::PortMayBeFree => continue,
            }
        };

        state.lock().await.set_relay(false);
        let app = axum::Router::new()
            .route("/request", get(request_handler))
            .route("/response", post(response_handler))
            .route("/proxy", post(proxy_handler))
            .with_state(Arc::clone(&state));
        tracing::info!("This MCP instance is HTTP server listening on {STUDIO_PLUGIN_PORT}");

        let mut close = close.clone();
        let served = axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                while !*close.borrow() {
                    if close.changed().await.is_err() {
                        break;
                    }
                }
            })
            .await;
        if let Err(error) = served {
            tracing::error!("The HTTP server stopped: {error:?}");
        }
        return;
    }
}
