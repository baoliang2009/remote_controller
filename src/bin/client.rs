//! Reverse-connecting client.
//!
//! Connects to the server, registers host metadata, then executes commands
//! and streams results back. All traffic is initiated by this client, so it
//! works behind NAT/firewalls as long as the server address is reachable.

use std::env;
use std::path::PathBuf;
use std::process::Command as StdCommand;
use std::time::Duration;

use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use sha2::{Digest, Sha256};
use tokio::io::AsyncReadExt;
use tokio::net::TcpStream;
use tokio::process::Command;
use tokio::sync::mpsc;
use tokio::time::sleep;

use zfj::{read_message, write_message, Message, MAX_FRAME_SIZE};


#[derive(Clone)]
struct Config {
    server: String,
    id: String,
    reconnect_ms: u64,
}

fn config() -> Config {
    let server = env::var("ZFJ_SERVER").unwrap_or_else(|_| "127.0.0.1:9000".to_string());
    let id = env::var("ZFJ_ID").unwrap_or_else(|_| hostname());
    let reconnect_ms = env::var("ZFJ_RECONNECT_MS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(3000);
    Config { server, id, reconnect_ms }
}

fn hostname() -> String {
    StdCommand::new("hostname")
        .output()
        .map(|o| String::from_utf8_lossy(&o.stdout).trim().to_string())
        .unwrap_or_else(|_| "unknown".to_string())
}

fn username() -> String {
    env::var("USER").or_else(|_| env::var("USERNAME")).unwrap_or_default()
}

fn os_string() -> String {
    format!("{} {}", env::consts::OS, env::consts::ARCH)
}

async fn connect_once(cfg: &Config) -> Result<(), String> {
    let mut stream = TcpStream::connect(&cfg.server)
        .await
        .map_err(|e| format!("connect: {e}"))?;

    write_message(
        &mut stream,
        &Message::Register {
            id: cfg.id.clone(),
            hostname: hostname(),
            username: username(),
            os: os_string(),
        },
    )
    .await
    .map_err(|e| format!("register: {e}"))?;

    eprintln!("[client] registered as '{}' to {}", cfg.id, cfg.server);

    // Tasks submit their outgoing messages here; one writer drains them so we
    // never have concurrent writers racing on the same socket.
    let (tx, mut rx) = mpsc::channel::<Message>(64);

    loop {
        tokio::select! {
            incoming = read_message(&mut stream) => {
                let msg = incoming.map_err(|e| format!("read: {e}"))?;
                let Some(msg) = msg else { return Err("server closed connection".to_string()) };
                match msg {
                    Message::Ping => {
                        tx.send(Message::Pong).await.map_err(|e| e.to_string())?;
                    }
                    Message::Exec { task_id, shell, argv } => {
                        let tx = tx.clone();
                        tokio::spawn(run_exec(task_id, shell, argv, tx));
                    }
                    Message::GetFile { task_id, path } => {
                        let tx = tx.clone();
                        tokio::spawn(send_file(task_id, path, tx));
                    }
                    _ => { /* ignore messages not meant for the client */ }
                }
            }
            outgoing = rx.recv() => {
                let Some(msg) = outgoing else { return Ok(()) };
                write_message(&mut stream, &msg)
                    .await
                    .map_err(|e| format!("write: {e}"))?;
            }
        }
    }
}

async fn run_exec(task_id: u64, shell: bool, argv: Vec<String>, tx: mpsc::Sender<Message>) {
    let result = if shell {
        let cmd = argv.join(" ");
        if cfg!(windows) {
            Command::new("cmd").arg("/C").arg(cmd).output().await
        } else {
            Command::new("sh").arg("-c").arg(cmd).output().await
        }
    } else if argv.is_empty() {
        Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, "empty argv"))
    } else {
        Command::new(&argv[0]).args(&argv[1..]).output().await
    };

    match result {
        Ok(out) => {
            let mut combined = out.stdout;
            combined.extend_from_slice(&out.stderr);
            // Bound each frame so we never exceed the protocol frame limit.
            let chunk_size = MAX_FRAME_SIZE / 2;
            for part in combined.chunks(chunk_size) {
                let text = String::from_utf8_lossy(part).to_string();
                if tx.send(Message::ExecOutput {
                    task_id,
                    chunk: text,
                    eof: false,
                }).await.is_err() {
                    return;
                }
            }
            let _ = tx.send(Message::ExecOutput { task_id, chunk: String::new(), eof: true }).await;
        }
        Err(e) => {
            let _ = tx.send(Message::Error {
                task_id,
                message: format!("exec failed: {e}"),
            }).await;
        }
    }
}

async fn send_file(task_id: u64, path: String, tx: mpsc::Sender<Message>) {
    let path = PathBuf::from(&path);
    let file = match tokio::fs::File::open(&path).await {
        Ok(f) => f,
        Err(e) => {
            let _ = tx.send(Message::Error {
                task_id,
                message: format!("open {}: {e}", path.display()),
            }).await;
            return;
        }
    };
    let meta = match file.metadata().await {
        Ok(m) => m,
        Err(e) => {
            let _ = tx.send(Message::Error {
                task_id,
                message: format!("stat {}: {e}", path.display()),
            }).await;
            return;
        }
    };
    let size = meta.len();

    // Leave headroom for JSON escaping / base64 of the chunk.
    let chunk_size = if MAX_FRAME_SIZE > 4096 {
        (MAX_FRAME_SIZE / 4) * 3
    } else {
       chunk_size_fallback()
    };

    let mut reader = file;
    let mut buf = vec![0u8; chunk_size];
    let mut hasher = Sha256::new();
    let mut index = 0u64;

    loop {
        let n = match reader.read(&mut buf).await {
            Ok(n) => n,
            Err(e) => {
                let _ = tx.send(Message::Error {
                    task_id,
                    message: format!("read {}: {e}", path.display()),
                }).await;
                return;
            }
        };
        if n == 0 {
            break;
        }
        index += 1;
        hasher.update(&buf[..n]);
        let data = BASE64.encode(&buf[..n]);
        if tx.send(Message::Chunk { task_id, index, data }).await.is_err() {
            return;
        }
    }

    let digest = hex::encode(hasher.finalize());
    let _ = tx.send(Message::FileDone { task_id, sha256: digest, size }).await;
}

fn chunk_size_fallback() -> usize {
    12 * 1024 * 1024
}

#[tokio::main]
async fn main() {
    let cfg = config();
    let mut delay = Duration::from_millis(cfg.reconnect_ms);

    loop {
        match connect_once(&cfg).await {
            Ok(()) => eprintln!("[client] connection finished cleanly"),
            Err(e) => eprintln!("[client] {e}"),
        }
        eprintln!("[client] reconnecting in {}ms", delay.as_millis());
        sleep(delay).await;
        // Simple linear backoff cap.
        if delay < Duration::from_secs(30) {
            delay = delay.saturating_mul(2);
        }
    }
}
