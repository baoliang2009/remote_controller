//! Monitoring / command server. Clients reverse-connect to this address.

mod console;
mod node;

use std::collections::HashMap;
use std::env;
use std::sync::atomic::AtomicU64;
use std::sync::Arc;

use tokio::net::TcpListener;
use tokio::sync::Mutex;

use crate::console::Console;
use crate::node::{serve_connection, PendingTasks, SharedMeta, SharedNodes};

fn listen_addr() -> String {
    env::var("ZFJ_LISTEN").unwrap_or_else(|_| "0.0.0.0:9000".to_string())
}

fn download_dir() -> std::path::PathBuf {
    env::var("ZFJ_DOWNLOAD_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|_| std::env::current_dir().unwrap_or_default().join("downloads"))
}

#[tokio::main]
async fn main() {
    let addr = listen_addr();
    let listener = match TcpListener::bind(&addr).await {
        Ok(l) => l,
        Err(e) => {
            eprintln!("failed to bind {addr}: {e}");
            std::process::exit(1);
        }
    };

    let download_dir = download_dir();
    if let Err(e) = tokio::fs::create_dir_all(&download_dir).await {
        eprintln!("failed to create download dir {}: {e}", download_dir.display());
    }

    let nodes: SharedNodes = Arc::new(Mutex::new(HashMap::new()));
    let meta: SharedMeta = Arc::new(Mutex::new(HashMap::new()));
    let pending: PendingTasks = Arc::new(Mutex::new(HashMap::new()));
    let next_task = Arc::new(AtomicU64::new(1));
    let next_session = Arc::new(AtomicU64::new(1));

    println!("Listening on {addr}  (downloads -> {})", download_dir.display());

    // Accept loop.
    {
        let nodes = nodes.clone();
        let meta = meta.clone();
        let pending = pending.clone();
        let next_task = next_task.clone();
        tokio::spawn(async move {
            loop {
                match listener.accept().await {
                    Ok((stream, peer)) => {
                        let nodes = nodes.clone();
                        let meta = meta.clone();
                        let pending = pending.clone();
                        let next_task = next_task.clone();
                        tokio::spawn(async move {
                            serve_connection(
                                stream,
                                peer.to_string(),
                                nodes,
                                meta,
                                pending,
                                next_task,
                            )
                            .await;
                        });
                    }
                    Err(e) => eprintln!("accept error: {e}"),
                }
            }
        });
    }

    // Operator console runs on the main task.
    Console {
        nodes,
        meta,
        pending,
        next_task,
        next_session,
        download_dir,
    }
    .run()
    .await;
}
