//! Operator console: parse commands, dispatch tasks, collect results.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use sha2::{Digest, Sha256};
use tokio::io::{self, AsyncBufReadExt, BufReader};
use tokio::sync::mpsc;
use tokio::time::timeout;

use zfj::Message;

use crate::node::{PendingTasks, SharedMeta, SharedNodes};

pub struct Console {
    pub nodes: SharedNodes,
    pub meta: SharedMeta,
    pub pending: PendingTasks,
    pub next_task: Arc<AtomicU64>,
    pub download_dir: PathBuf,
}

impl Console {
    pub async fn run(&self) {
        let stdin = BufReader::new(io::stdin());
        let mut lines = stdin.lines();

        println!("Type 'help' for commands.");
        loop {
            print!("zfj> ");
            use tokio::io::AsyncWriteExt;
            let _ = tokio::io::stdout().flush().await;

            let line = match lines.next_line().await {
                Ok(Some(l)) => l,
                Ok(None) => break,
                Err(e) => {
                    eprintln!("read line: {e}");
                    break;
                }
            };
            let line = line.trim();
            if line.is_empty() {
                continue;
            }
            self.handle_line(line).await;
        }
    }

    async fn handle_line(&self, line: &str) {
        let mut parts = shell_split(line);
        let cmd = parts.remove(0).to_lowercase();
        match cmd.as_str() {
            "help" => print_help(),
            "nodes" => self.list_nodes().await,
            "exec" => self.exec(parts).await,
            "get" => self.get_file(parts).await,
            "quit" | "exit" => std::process::exit(0),
            _ => println!("unknown command: {cmd} (try 'help')"),
        }
    }

    async fn list_nodes(&self) {
        let meta = self.meta.lock().await;
        if meta.is_empty() {
            println!("No connected nodes.");
            return;
        }
        println!("{:<24} {:<20} {:<12} {:<8} {:<24} {}",
                 "ID", "HOSTNAME", "USER", "OS", "ADDR", "LAST_SEEN");
        for n in meta.values() {
            println!("{:<24} {:<20} {:<12} {:<8} {:<24} {}",
                     trunc(&n.id, 24), trunc(&n.hostname, 20), trunc(&n.username, 12),
                     trunc(&n.os, 8), trunc(&n.addr, 24), n.last_seen);
        }
    }

    async fn exec(&self, args: Vec<String>) {
        // exec [--timeout SECS] [--shell] <node> <command...>
        let mut timeout_secs = 60u64;
        let mut shell = false;
        let mut i = 0;
        while i < args.len() {
            match args[i].as_str() {
                "--timeout" => {
                    if i + 1 >= args.len() {
                        println!("--timeout requires a value");
                        return;
                    }
                    timeout_secs = match args[i + 1].parse() {
                        Ok(v) => v,
                        Err(_) => { println!("invalid timeout"); return; }
                    };
                    i += 2;
                }
                "--shell" => { shell = true; i += 1; }
                _ => break,
            }
        }
        let rest = &args[i..];
        if rest.len() < 2 {
            println!("usage: exec [--timeout SECS] [--shell] <node> <command...>");
            return;
        }
        let node = &rest[0];
        let argv = rest[1..].to_vec();

        let Some(tx) = self.nodes.lock().await.get(node).map(|n| n.tx.clone()) else {
            println!("node '{node}' not connected (see 'nodes')");
            return;
        };

        let task_id = self.next_task.fetch_add(1, Ordering::Relaxed);
        let (res_tx, mut res_rx) = mpsc::channel::<Message>(64);
        self.pending.lock().await.insert(task_id, res_tx.clone());
        drop(res_tx);

        if tx.send(Message::Exec { task_id, shell, argv }).await.is_err() {
            println!("failed to send task to node");
            self.pending.lock().await.remove(&task_id);
            return;
        }

        eprintln!("[task {task_id}] exec on '{node}'");
        let dur = Duration::from_secs(timeout_secs);
        let collect = async {
            while let Some(msg) = res_rx.recv().await {
                match msg {
                    Message::ExecOutput { chunk, eof, .. } => {
                        print!("{chunk}");
                        use tokio::io::AsyncWriteExt;
                        let _ = tokio::io::stdout().flush().await;
                        if eof { break; }
                    }
                    Message::Error { message, .. } => {
                        eprintln!("[task {task_id}] error: {message}");
                        break;
                    }
                    _ => {}
                }
            }
        };

        match timeout(dur, collect).await {
            Ok(()) => println!(),
            Err(_) => println!("\n[task {task_id}] timed out after {timeout_secs}s"),
        }
        self.pending.lock().await.remove(&task_id);
    }

    async fn get_file(&self, args: Vec<String>) {
        // get <node> <remote_path> [local_name]
        if args.len() < 2 {
            println!("usage: get <node> <remote_path> [local_name]");
            return;
        }
        let node = &args[0];
        let remote = &args[1];
        let local_name = args.get(2).cloned().unwrap_or_else(|| {
            PathBuf::from(remote)
                .file_name()
                .map(|s| s.to_string_lossy().to_string())
                .unwrap_or_else(|| "download.bin".to_string())
        });

        let Some(tx) = self.nodes.lock().await.get(node).map(|n| n.tx.clone()) else {
            println!("node '{node}' not connected (see 'nodes')");
            return;
        };

        let task_id = self.next_task.fetch_add(1, Ordering::Relaxed);
        let (res_tx, mut res_rx) = mpsc::channel::<Message>(64);
        self.pending.lock().await.insert(task_id, res_tx.clone());
        drop(res_tx);

        if tx.send(Message::GetFile { task_id, path: remote.clone() }).await.is_err() {
            println!("failed to send task to node");
            self.pending.lock().await.remove(&task_id);
            return;
        }

        eprintln!("[task {task_id}] get {remote} from '{node}'");

        let dest = self.download_dir.join(&local_name);
        let tmp = self.download_dir.join(format!(".{local_name}.{task_id}.part"));
        let dur = Duration::from_secs(300);

        let result = timeout(dur, async {
            let mut hasher = Sha256::new();
            let mut size = 0u64;
            let mut file = match tokio::fs::File::create(&tmp).await {
                Ok(f) => f,
                Err(e) => return Err(format!("create {}: {e}", tmp.display())),
            };
            use tokio::io::AsyncWriteExt as _;

            while let Some(msg) = res_rx.recv().await {
                match msg {
                    Message::Chunk { data, .. } => {
                        let bytes = match BASE64.decode(&data) {
                            Ok(b) => b,
                            Err(e) => return Err(format!("bad base64 chunk: {e}")),
                        };
                        hasher.update(&bytes);
                        size += bytes.len() as u64;
                        if let Err(e) = file.write_all(&bytes).await {
                            return Err(format!("write: {e}"));
                        }
                    }
                    Message::FileDone { sha256, size: s, .. } => {
                        if let Err(e) = file.flush().await {
                            return Err(format!("flush: {e}"));
                        }
                        drop(file);
                        let actual = hex::encode(hasher.finalize());
                        if actual != sha256 {
                            let _ = tokio::fs::remove_file(&tmp).await;
                            return Err(format!(
                                "checksum mismatch: expected {sha256}, got {actual}"
                            ));
                        }
                        if size != s {
                            let _ = tokio::fs::remove_file(&tmp).await;
                            return Err(format!("size mismatch: expected {s}, got {size}"));
                        }
                        if let Err(e) = tokio::fs::rename(&tmp, &dest).await {
                            return Err(format!("rename: {e}"));
                        }
                        return Ok((size, sha256));
                    }
                    Message::Error { message, .. } => {
                        let _ = tokio::fs::remove_file(&tmp).await;
                        return Err(message);
                    }
                    _ => {}
                }
            }
            let _ = tokio::fs::remove_file(&tmp).await;
            Err("connection closed before completion".to_string())
        }).await;

        self.pending.lock().await.remove(&task_id);
        match result {
            Ok(Ok((size, sha))) => println!("[task {task_id}] saved {} ({} bytes) sha256={}", dest.display(), size, sha),
            Ok(Err(e)) => eprintln!("[task {task_id}] failed: {e}"),
            Err(_) => {
                let _ = tokio::fs::remove_file(&tmp).await;
                eprintln!("[task {task_id}] timed out");
            }
        }
    }
}

fn print_help() {
    println!(
        "Commands:\n\
         \x20 nodes                              List connected clients\n\
         \x20 exec [--timeout S] [--shell] <node> <cmd...>\n\
         \x20                                    Run a command on a node\n\
         \x20 get <node> <remote_path> [local]   Pull a file from a node\n\
         \x20 quit                               Exit the server"
    );
}

/// POSIX-like shell splitter honouring single/double quotes and backslash escapes.
fn shell_split(s: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    let mut chars = s.chars().peekable();
    let mut quote: Option<char> = None;
    let mut started = false;

    while let Some(c) = chars.next() {
        match quote {
            Some(q) => {
                if c == q {
                    quote = None;
                } else if c == '\\' && q == '"' {
                    if let Some(n) = chars.next() { cur.push(n); }
                } else {
                    cur.push(c);
                }
                started = true;
            }
            None => match c {
                '\'' | '"' => { quote = Some(c); started = true; }
                '\\' => {
                    if let Some(n) = chars.next() { cur.push(n); }
                    started = true;
                }
                c if c.is_whitespace() => {
                    if started { out.push(std::mem::take(&mut cur)); started = false; }
                }
                _ => { cur.push(c); started = true; }
            },
        }
    }
    if started { out.push(cur); }
    out
}

fn trunc(s: &str, n: usize) -> String {
    if s.chars().count() <= n {
        s.to_string()
    } else {
        let mut t: String = s.chars().take(n.saturating_sub(1)).collect();
        t.push('…');
        t
    }
}
