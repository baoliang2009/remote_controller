//! Operator console: parse commands, dispatch tasks, collect results.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use sha2::{Digest, Sha256};
use tokio::io::{self, AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;
use tokio::time::timeout;

use zfj::Message;

use crate::node::{last_seen_string, PendingTasks, SharedMeta, SharedNodes};

pub struct Console {
    pub nodes: SharedNodes,
    pub meta: SharedMeta,
    pub pending: PendingTasks,
    pub next_task: Arc<AtomicU64>,
    pub next_session: Arc<AtomicU64>,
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
            "shell" => self.open_session(parts).await,
            "sessions" => self.list_sessions().await,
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
                     trunc(&n.os, 8), trunc(&n.addr, 24), last_seen_string(n.last_seen));
        }
    }

    async fn exec(&self, args: Vec<String>) {
        // exec [--timeout SECS] [--no-shell] <node> <command...>
        let mut timeout_secs = 60u64;
        let mut shell = true; // default to shell so pipes/redirections work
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
                "--no-shell" => { shell = false; i += 1; }
                _ => break,
            }
        }
        let rest = &args[i..];
        if rest.len() < 2 {
            println!("usage: exec [--timeout SECS] [--no-shell] <node> <command...>");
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

        let dur = Duration::from_secs(timeout_secs);
        let collect = async {
            while let Some(msg) = res_rx.recv().await {
                match msg {
                    Message::ExecOutput { chunk, eof, .. } => {
                        print!("{chunk}");
                        let _ = tokio::io::stdout().flush().await;
                        if eof { break; }
                    }
                    Message::ExecDone { exit_code, duration_ms, .. } => {
                        println!("\n[exit {exit_code}] ({:.2}s)", duration_ms as f64 / 1000.0);
                    }
                    Message::Error { message, .. } => {
                        eprintln!("\n[task {task_id}] error: {message}");
                        break;
                    }
                    _ => {}
                }
            }
        };

        match timeout(dur, collect).await {
            Ok(()) => {}
            Err(_) => println!("\n[task {task_id}] timed out after {timeout_secs}s"),
        }
        self.pending.lock().await.remove(&task_id);
    }

    async fn list_sessions(&self) {
        let pending = self.pending.lock().await;
        let sessions: Vec<u64> = pending.keys()
            .copied()
            .filter(|k| *k >= u64::MAX / 2)
            .collect();
        if sessions.is_empty() {
            println!("No active sessions.");
            return;
        }
        println!("Active sessions:");
        for sid in sessions {
            println!("  session {sid}");
        }
    }

    async fn open_session(&self, args: Vec<String>) {
        if args.len() != 1 {
            println!("usage: shell <node>");
            return;
        }
        let node = &args[0];
        let Some(tx) = self.nodes.lock().await.get(node).map(|n| n.tx.clone()) else {
            println!("node '{node}' not connected (see 'nodes')");
            return;
        };

        let sid = u64::MAX / 2 + self.next_session.fetch_add(1, Ordering::Relaxed);
        let (res_tx, mut res_rx) = mpsc::channel::<Message>(64);
        self.pending.lock().await.insert(sid, res_tx.clone());
        drop(res_tx);

        if tx.send(Message::SessionOpen { session_id: sid }).await.is_err() {
            println!("failed to open session on node");
            self.pending.lock().await.remove(&sid);
            return;
        }

        let opened = timeout(Duration::from_secs(10), async {
            while let Some(msg) = res_rx.recv().await {
                if let Message::SessionOpened { .. } = msg { return true; }
            }
            false
        }).await;
        match opened {
            Ok(true) => println!("session {sid} on '{node}' ready. Type 'exit' to close."),
            _ => {
                eprintln!("failed to start session (timeout or closed)");
                self.pending.lock().await.remove(&sid);
                return;
            }
        }

        let stdin = BufReader::new(io::stdin());
        let mut lines = stdin.lines();
        loop {
            print!("{node}> ");
            let _ = tokio::io::stdout().flush().await;
            let line = match lines.next_line().await {
                Ok(Some(l)) => l,
                Ok(None) => break,
                Err(e) => { eprintln!("read line: {e}"); break; }
            };
            let trimmed = line.trim();
            if trimmed == "exit" || trimmed == "quit" {
                break;
            }
            if trimmed.is_empty() { continue; }
            if trimmed == "help" {
                println!("session commands: <any shell command>, help, exit/quit");
                continue;
            }

            if tx.send(Message::SessionInput { session_id: sid, input: line.clone() }).await.is_err() {
                eprintln!("session connection lost");
                break;
            }

            let done = timeout(Duration::from_secs(300), async {
                while let Some(msg) = res_rx.recv().await {
                    match msg {
                        Message::SessionOutput { chunk, .. } => {
                            print!("{chunk}\n");
                            let _ = tokio::io::stdout().flush().await;
                        }
                        Message::SessionInfo { exit_code, duration_ms, .. } => {
                            println!("[exit {exit_code}] ({:.2}s)", duration_ms as f64 / 1000.0);
                            return true;
                        }
                        Message::SessionClosed { .. } => return false,
                        Message::Error { message, .. } => { eprintln!("error: {message}"); return false; }
                        _ => {}
                    }
                }
                false
            }).await;

            match done {
                Ok(false) => { eprintln!("session closed"); break; }
                Err(_) => { eprintln!("command timed out"); break; }
                Ok(true) => {}
            }
        }

        let _ = tx.send(Message::SessionClose { session_id: sid }).await;
        self.pending.lock().await.remove(&sid);
        println!("session {sid} closed.");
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

        let root = self.download_dir.join(&local_name);
        let dur = Duration::from_secs(300);

        let result = timeout(dur, async {
            use tokio::io::AsyncWriteExt as _;

            // Collection state for the (possibly multiple) files in this task.
            struct CurFile {
                rel: String,
                dest: std::path::PathBuf,
                tmp: std::path::PathBuf,
                file: tokio::fs::File,
                hasher: sha2::Sha256,
                size: u64,
            }
            let mut cur: Option<CurFile> = None;
            let mut is_dir = false;
            let mut file_count = 0u64;
            let mut total_size = 0u64;

            while let Some(msg) = res_rx.recv().await {
                match msg {
                    Message::DirStarted { .. } => {
                        is_dir = true;
                        if let Err(e) = tokio::fs::create_dir_all(&root).await {
                            return Err(format!("create {}: {e}", root.display()));
                        }
                    }
                    Message::Chunk { data, rel_path, .. } => {
                        let bytes = match BASE64.decode(&data) {
                            Ok(b) => b,
                            Err(e) => return Err(format!("bad base64 chunk: {e}")),
                        };
                        // Start a new file whenever the relative path changes.
                        if cur.as_ref().map(|c| c.rel.as_str()) != Some(rel_path.as_str()) {
                            if let Some(mut c) = cur.take() {
                                let _ = c.file.flush().await;
                            }
                            // An empty rel_path means a single-file transfer:
                            // write directly to root. Otherwise validate and join.
                            let dest = if rel_path.is_empty() {
                                root.clone()
                            } else {
                                match safe_join(&root, &rel_path) {
                                    Some(p) => p,
                                    None => return Err(format!("unsafe relative path: {rel_path}")),
                                }
                            };
                            if let Some(parent) = dest.parent() {
                                if let Err(e) = tokio::fs::create_dir_all(parent).await {
                                    return Err(format!("create {}: {e}", parent.display()));
                                }
                            }
                            let tmp = std::path::PathBuf::from(format!("{}.{}.part", dest.display(), std::process::id()));
                            let file = match tokio::fs::File::create(&tmp).await {
                                Ok(f) => f,
                                Err(e) => return Err(format!("create {}: {e}", tmp.display())),
                            };
                            cur = Some(CurFile {
                                rel: rel_path,
                                dest,
                                tmp,
                                file,
                                hasher: Sha256::new(),
                                size: 0,
                            });
                        }
                        let c = cur.as_mut().unwrap();
                        c.hasher.update(&bytes);
                        c.size += bytes.len() as u64;
                        if let Err(e) = c.file.write_all(&bytes).await {
                            return Err(format!("write: {e}"));
                        }
                    }
                    Message::FileDone { sha256, size: s, .. } => {
                        let mut c = match cur.take() {
                            Some(c) => c,
                            None => return Err("FileDone without Chunk".to_string()),
                        };
                        if let Err(e) = c.file.flush().await {
                            return Err(format!("flush: {e}"));
                        }
                        drop(c.file);
                        let actual = hex::encode(c.hasher.finalize());
                        if actual != sha256 {
                            let _ = tokio::fs::remove_file(&c.tmp).await;
                            return Err(format!(
                                "checksum mismatch for {}: expected {sha256}, got {actual}",
                                c.rel
                            ));
                        }
                        if c.size != s {
                            let _ = tokio::fs::remove_file(&c.tmp).await;
                            return Err(format!(
                                "size mismatch for {}: expected {s}, got {}", c.rel, c.size
                            ));
                        }
                        if let Err(e) = tokio::fs::rename(&c.tmp, &c.dest).await {
                            return Err(format!("rename: {e}"));
                        }
                        file_count += 1;
                        total_size += c.size;
                        if !is_dir {
                            return Ok((c.size, sha256, String::new()));
                        }
                    }
                    Message::DirDone { file_count: n, total_size: t, .. } => {
                        return Ok((t, String::new(), format!(
                            "directory saved to {} ({} files, {} bytes; server reported {} files, {} bytes)",
                            root.display(), file_count, total_size, n, t
                        )));
                    }
                    Message::Error { message, .. } => {
                        if let Some(c) = cur.take() {
                            let _ = tokio::fs::remove_file(&c.tmp).await;
                        }
                        return Err(message);
                    }
                    _ => {}
                }
            }
            if let Some(c) = cur.take() {
                let _ = tokio::fs::remove_file(&c.tmp).await;
            }
            Err("connection closed before completion".to_string())
        }).await;

        self.pending.lock().await.remove(&task_id);
        match result {
            Ok(Ok((size, sha, summary))) => {
                if summary.is_empty() {
                    println!("[task {task_id}] saved {} ({} bytes) sha256={}", root.display(), size, sha);
                } else {
                    println!("[task {task_id}] {summary}");
                }
            }
            Ok(Err(e)) => eprintln!("[task {task_id}] failed: {e}"),
            Err(_) => eprintln!("[task {task_id}] timed out"),
        }
    }
}

/// Join a client-supplied relative path onto `root`, rejecting absolute paths
/// and any `..` components so a malicious client cannot escape the download dir.
fn safe_join(root: &std::path::Path, rel: &str) -> Option<std::path::PathBuf> {
    if rel.is_empty() {
        return None;
    }
    let rel = std::path::Path::new(rel);
    if rel.is_absolute() {
        return None;
    }
    for part in rel.components() {
        if matches!(part, std::path::Component::ParentDir) {
            return None;
        }
    }
    Some(root.join(rel))
}

fn print_help() {
    println!(
        "Commands:\n\
         \x20 nodes                              List connected clients\n\
         \x20 exec [--timeout S] [--no-shell] <node> <cmd...>\n\
         \x20                                    Run a command (streams output + exit code)\n\
         \x20 shell <node>                       Open persistent interactive shell on a node\n\
         \x20 sessions                           List active sessions\n\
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
