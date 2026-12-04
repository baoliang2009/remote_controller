//! Per-client connection state and the heartbeat loop.

use std::collections::HashMap;
use std::sync::atomic::AtomicU64;
use std::sync::Arc;
use std::time::Duration;

use tokio::net::TcpStream;
use tokio::sync::{mpsc, Mutex};
use tokio::time::sleep;

use zfj::{read_message, write_message, Message};

pub type SharedNodes = Arc<Mutex<HashMap<String, NodeHandle>>>;
pub type PendingTasks = Arc<Mutex<HashMap<u64, mpsc::Sender<Message>>>>;

/// A channel to one client's dedicated writer task.
#[derive(Clone)]
pub struct NodeHandle {
    pub tx: mpsc::Sender<Message>,
}

#[derive(Clone, Debug)]
pub struct NodeInfo {
    pub id: String,
    pub hostname: String,
    pub username: String,
    pub os: String,
    pub addr: String,
    pub connected: bool,
    pub last_seen: u64,
}

impl NodeInfo {
    fn from_register(id: String, hostname: String, username: String, os: String, addr: String) -> Self {
        NodeInfo { id, hostname, username, os, addr, connected: true, last_seen: unix_secs() }
    }
}

pub fn unix_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}

/// Format a unix timestamp as a best-effort relative time ("Ns ago" ... "Nd ago").
pub fn last_seen_string(secs: u64) -> String {
    let delta = unix_secs().saturating_sub(secs);
    if delta < 60 {
        format!("{delta}s ago")
    } else if delta < 3600 {
        format!("{}m ago", delta / 60)
    } else if delta < 86400 {
        format!("{}h ago", delta / 3600)
    } else {
        format!("{}d ago", delta / 86400)
    }
}

/// Metadata collected at registration, kept in the shared registry for `nodes`.
pub type SharedMeta = Arc<Mutex<HashMap<String, NodeInfo>>>;

/// Handle one reverse connection for its whole lifetime.
pub async fn serve_connection(
    stream: TcpStream,
    addr: String,
    nodes: SharedNodes,
    meta: SharedMeta,
    pending: PendingTasks,
    next_task: Arc<AtomicU64>,
) {
    let (mut reader, mut writer_half) = stream.into_split();

    // Wait for the mandatory first Register message.
    let info = match read_message(&mut reader).await {
        Ok(Some(Message::Register { id, hostname, username, os })) => {
            NodeInfo::from_register(id, hostname, username, os, addr)
        }
        other => {
            eprintln!("[server] bad register from {addr}: {other:?}");
            return;
        }
    };
    let id = info.id.clone();
    eprintln!("[server] node '{id}' connected ({})", info.addr);

    // Dedicated writer: drains the mpsc queue and writes to the socket.
    let (tx, mut rx) = mpsc::channel::<Message>(64);
    {
        let mut map = nodes.lock().await;
        map.insert(id.clone(), NodeHandle { tx: tx.clone() });
        meta.lock().await.insert(id.clone(), info);
    }

    let writer = tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            if write_message(&mut writer_half, &msg).await.is_err() {
                break;
            }
        }
    });

    // Regular keepalive.
    let hb_tx = tx.clone();
    let heartbeat = tokio::spawn(async move {
        loop {
            sleep(Duration::from_secs(15)).await;
            if hb_tx.send(Message::Ping).await.is_err() {
                break;
            }
        }
    });

    loop {
        match read_message(&mut reader).await {
            Ok(Some(msg)) => {
                dispatch(msg, &pending, &meta, &id, &next_task).await;
            }
            Ok(None) => break,
            Err(e) => {
                eprintln!("[server] node '{id}' read error: {e}");
                break;
            }
        }
    }

    heartbeat.abort();
    writer.abort();
    nodes.lock().await.remove(&id);
    if let Some(m) = meta.lock().await.get_mut(&id) {
        m.connected = false;
    }
    eprintln!("[server] node '{id}' disconnected");
}

async fn dispatch(
    msg: Message,
    pending: &PendingTasks,
    meta: &SharedMeta,
    id: &str,
    _next_task: &Arc<AtomicU64>,
) {
    match msg {
        Message::Pong => {
            if let Some(m) = meta.lock().await.get_mut(id) {
                m.last_seen = unix_secs();
            }
        }
        Message::ExecOutput { task_id, chunk, eof } => {
            if let Some(tx) = pending.lock().await.get(&task_id) {
                let _ = tx.send(Message::ExecOutput { task_id, chunk, eof }).await;
            }
        }
        Message::Chunk { task_id, index, data, rel_path } => {
            if let Some(tx) = pending.lock().await.get(&task_id) {
                let _ = tx.send(Message::Chunk { task_id, index, data, rel_path }).await;
            }
        }
        Message::FileDone { task_id, sha256, size, rel_path } => {
            if let Some(tx) = pending.lock().await.get(&task_id) {
                let _ = tx.send(Message::FileDone { task_id, sha256, size, rel_path }).await;
            }
        }
        Message::DirStarted { task_id } => {
            if let Some(tx) = pending.lock().await.get(&task_id) {
                let _ = tx.send(Message::DirStarted { task_id }).await;
            }
        }
        Message::DirDone { task_id, file_count, total_size } => {
            if let Some(tx) = pending.lock().await.get(&task_id) {
                let _ = tx.send(Message::DirDone { task_id, file_count, total_size }).await;
            }
        }
        Message::Error { task_id, message } => {
            if let Some(tx) = pending.lock().await.get(&task_id) {
                let _ = tx.send(Message::Error { task_id, message }).await;
            }
        }
        Message::ExecDone { task_id, exit_code, duration_ms } => {
            if let Some(tx) = pending.lock().await.get(&task_id) {
                let _ = tx.send(Message::ExecDone { task_id, exit_code, duration_ms }).await;
            }
        }
        Message::SessionOpened { session_id } => {
            if let Some(tx) = pending.lock().await.get(&session_id) {
                let _ = tx.send(Message::SessionOpened { session_id }).await;
            }
        }
        Message::SessionOutput { session_id, chunk, eof } => {
            if let Some(tx) = pending.lock().await.get(&session_id) {
                let _ = tx.send(Message::SessionOutput { session_id, chunk, eof }).await;
            }
        }
        Message::SessionInfo { session_id, exit_code, duration_ms } => {
            if let Some(tx) = pending.lock().await.get(&session_id) {
                let _ = tx.send(Message::SessionInfo { session_id, exit_code, duration_ms }).await;
            }
        }
        Message::SessionClosed { session_id } => {
            if let Some(tx) = pending.lock().await.get(&session_id) {
                let _ = tx.send(Message::SessionClosed { session_id }).await;
            }
        }
        _ => {}
    }
}
