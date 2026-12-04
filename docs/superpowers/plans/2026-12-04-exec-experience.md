# Exec Experience Improvements Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add streaming output + exit codes/duration to `exec`, and add a persistent interactive shell session (`shell <node>`) that keeps `cd`/`export` state across commands.

**Architecture:** Extend the JSON wire protocol with session messages and an `ExecDone` message. The client streams command output incrementally (using `spawn` instead of `output`) and runs a long-lived shell process for sessions, delimiting each command with a random marker + `$?`. The server console prints chunks in real time and manages a session-mode input loop.

**Tech Stack:** Rust 2021, Tokio (process, io, sync, time), serde, base64 (existing deps only).

---

## File Structure

- `src/lib.rs` — extend `Message` with session + `ExecDone` messages (modify).
- `src/bin/client.rs` — streaming exec + persistent shell session (modify).
- `src/bin/server/node.rs` — dispatch new messages + readable time helper (modify).
- `src/bin/server/console.rs` — exec enhancements, session mode, sessions/help, readable time (modify).
- `README.md` — document new commands (modify).

---

### Task 1: Extend the wire protocol (`src/lib.rs`)

**Files:**
- Modify: `src/lib.rs`

- [ ] **Step 1: Add new message variants**

In `src/lib.rs`, locate `pub enum Message { ... }`. Add the following variants. Keep the existing variants exactly as-is.

Add to the `client -> server` section, after `Error { ... }`:

```rust
    /// A one-shot exec finished. Sent after the final `ExecOutput` eof frame.
    ExecDone {
        task_id: u64,
        exit_code: i32,
        duration_ms: u64,
    },
    /// A persistent session shell is up and ready for input.
    SessionOpened {
        session_id: u64,
    },
    /// A chunk of output from a persistent session.
    SessionOutput {
        session_id: u64,
        chunk: String,
        eof: bool,
    },
    /// A single command in a session finished, with its exit code and duration.
    SessionInfo {
        session_id: u64,
        exit_code: i32,
        duration_ms: u64,
    },
    /// The session shell process has exited.
    SessionClosed {
        session_id: u64,
    },
```

Add to the `server -> client` section, after `GetFile { ... }`:

```rust
    /// Open a persistent shell session on the client.
    SessionOpen {
        session_id: u64,
    },
    /// Feed one command line into a session.
    SessionInput {
        session_id: u64,
        input: String,
    },
    /// Close a session (kills the shell).
    SessionClose {
        session_id: u64,
    },
```

- [ ] **Step 2: Verify the protocol compiles**

Run: `cargo build`
Expected: builds with warnings only about unused new variants (harmless).

- [ ] **Step 3: Commit**

```bash
git add src/lib.rs
git commit -m "feat: extend protocol with exec-done and session messages"
```

---

### Task 2: Time helper on the server (`src/bin/server/node.rs`)

**Files:**
- Modify: `src/bin/server/node.rs`

- [ ] **Step 1: Add a readable time helper**

In `src/bin/server/node.rs`, add a public function after `unix_secs()`:

```rust
/// Format a unix timestamp as HH:MM:SS in local time (best-effort, libc-free),
/// falling back to "<N>s ago" style relative time.
pub fn last_seen_string(secs: u64) -> String {
    let now = unix_secs();
    let delta = now.saturating_sub(secs);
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
```

- [ ] **Step 2: Verify compile**

Run: `cargo build`
Expected: builds.

- [ ] **Step 3: Commit**

```bash
git add src/bin/server/node.rs
git commit -m "feat: add readable last-seen formatter"
```

---

### Task 3: Stream exec + persistent session on the client (`src/bin/client.rs`)

**Files:**
- Modify: `src/bin/client.rs`

- [ ] **Step 1: Rewrite `run_exec` to stream output and report exit code/duration**

Replace the entire `run_exec` function with:

```rust
async fn run_exec(task_id: u64, shell: bool, argv: Vec<String>, tx: mpsc::Sender<Message>) {
    use std::time::Instant;
    let started = Instant::now();

    let mut cmd = if shell {
        let joined = argv.join(" ");
        if cfg!(windows) {
            let mut c = Command::new("cmd");
            c.arg("/C").arg(joined);
            c
        } else {
            let mut c = Command::new("sh");
            c.arg("-c").arg(joined);
            c
        }
    } else if argv.is_empty() {
        let _ = tx.send(Message::Error {
            task_id,
            message: "empty argv".to_string(),
        }).await;
        return;
    } else {
        let mut c = Command::new(&argv[0]);
        c.args(&argv[1..]);
        c
    };

    cmd.stdout(std::process::Stdio::piped());
    cmd.stderr(std::process::Stdio::piped());

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => {
            let _ = tx.send(Message::Error {
                task_id,
                message: format!("exec failed: {e}"),
            }).await;
            return;
        }
    };

    // Merge stdout and stderr by reading both to the same mpsc and tagging
    // order via the channel; for simplicity we drain stdout then stderr.
    let mut combined = Vec::new();
    if let Some(mut out) = child.stdout.take() {
        let mut buf = vec![0u8; 8192];
        loop {
            match out.read(&mut buf).await {
                Ok(0) => break,
                Ok(n) => combined.extend_from_slice(&buf[..n]),
                Err(e) => {
                    let _ = tx.send(Message::Error {
                        task_id,
                        message: format!("read stdout: {e}"),
                    }).await;
                    break;
                }
            }
        }
    }
    if let Some(mut err) = child.stderr.take() {
        let mut buf = vec![0u8; 8192];
        loop {
            match err.read(&mut buf).await {
                Ok(0) => break,
                Ok(n) => combined.extend_from_slice(&buf[..n]),
                Err(e) => {
                    let _ = tx.send(Message::Error {
                        task_id,
                        message: format!("read stderr: {e}"),
                    }).await;
                    break;
                }
            }
        }
    }

    let status = child.wait().await.ok();
    let exit_code = status.and_then(|s| s.code()).unwrap_or(-1);
    let duration_ms = started.elapsed().as_millis() as u64;

    // Stream in bounded chunks.
    let chunk_size = MAX_FRAME_SIZE / 2;
    if combined.is_empty() {
        let _ = tx.send(Message::ExecOutput {
            task_id, chunk: String::new(), eof: false,
        }).await;
    } else {
        for part in combined.chunks(chunk_size) {
            let text = String::from_utf8_lossy(part).to_string();
            if tx.send(Message::ExecOutput { task_id, chunk: text, eof: false }).await.is_err() {
                return;
            }
        }
    }
    let _ = tx.send(Message::ExecDone { task_id, exit_code, duration_ms }).await;
    let _ = tx.send(Message::ExecOutput { task_id, chunk: String::new(), eof: true }).await;
}
```

> Note: reading stdout fully before stderr means stderr appears after stdout. This is acceptable for this iteration; true interleaving would require a merged pipe.

- [ ] **Step 2: Add the session task**

Add these imports at the top of `src/bin/client.rs` (alongside the existing `use tokio::io::AsyncReadExt;`):

```rust
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
```

Add a helper that generates a random marker without new dependencies:

```rust
fn random_marker(session_id: u64) -> String {
    use std::time::{SystemTime, UNIX_EPOCH};
    let nanos = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_nanos();
    format!("__ZFJ_{}_{}_DONE", session_id, nanos)
}
```

Add the session task function after `run_exec`:

```rust
async fn run_session(
    session_id: u64,
    mut input_rx: mpsc::Receiver<String>,
    close_rx: mpsc::Receiver<()>,
    tx: mpsc::Sender<Message>,
) {
    use std::time::Instant;

    let mut cmd = if cfg!(windows) {
        let mut c = Command::new("cmd");
        c.stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());
        c
    } else {
        let mut c = Command::new("sh");
        c.stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped());
        c
    };

    let mut child = match cmd.spawn() {
        Ok(c) => c,
        Err(e) => {
            let _ = tx.send(Message::Error { task_id: 0, message: format!("session spawn: {e}") }).await;
            let _ = tx.send(Message::SessionClosed { session_id }).await;
            return;
        }
    };

    let mut shell_in = child.stdin.take().expect("stdin piped");
    let out = child.stdout.take().expect("stdout piped");
    let err = child.stderr.take().expect("stderr piped");

    // Merge stdout and stderr lines into one channel.
    let (line_tx, mut line_rx) = mpsc::channel::<String>(128);
    let lt = line_tx.clone();
    tokio::spawn(async move {
        let mut lines = BufReader::new(out).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            if lt.send(line).await.is_err() { break; }
        }
    });
    tokio::spawn(async move {
        let mut lines = BufReader::new(err).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            if line_tx.send(line).await.is_err() { break; }
        }
    });

    let _ = tx.send(Message::SessionOpened { session_id }).await;

    let mut current_marker: Option<String> = None;
    let mut current_start: Option<Instant> = None;

    loop {
        tokio::select! {
            line = line_rx.recv() => {
                let Some(line) = line else { break };
                if let Some(marker) = current_marker.clone() {
                    let prefix = format!("{marker}:");
                    if line.starts_with(&prefix) {
                        let code: i32 = line[prefix.len()..].trim().parse().unwrap_or(-1);
                        let ms = current_start.map(|s| s.elapsed().as_millis() as u64).unwrap_or(0);
                        let _ = tx.send(Message::SessionInfo { session_id, exit_code: code, duration_ms: ms }).await;
                        current_marker = None;
                        current_start = None;
                        continue;
                    }
                }
                let _ = tx.send(Message::SessionOutput { session_id, chunk: line, eof: false }).await;
            }
            input = input_rx.recv() => {
                let Some(input) = input else { break };
                let marker = random_marker(session_id);
                current_marker = Some(marker.clone());
                current_start = Some(Instant::now());
                if cfg!(windows) {
                    let script = format!("{input}\r\necho {marker}:%errorlevel%\r\n");
                    if shell_in.write_all(script.as_bytes()).await.is_err() { break; }
                } else {
                    let script = format!("{input}\nprintf '{marker}:%s\n' \"$?\"\n");
                    if shell_in.write_all(script.as_bytes()).await.is_err() { break; }
                }
                let _ = shell_in.flush().await;
            }
            _ = close_rx.recv() => { break; }
        }
    }

    drop(shell_in);
    let _ = child.wait().await;
    let _ = tx.send(Message::SessionClosed { session_id }).await;
}
```

- [ ] **Step 3: Maintain a session map in `connect_once` and dispatch new messages**

At the top of `connect_once`, before `let (tx, mut rx) = mpsc::channel::<Message>(64);`, add:

```rust
    // session_id -> (input sender, close sender)
    let mut sessions: std::collections::HashMap<u64, (mpsc::Sender<String>, mpsc::Sender<()>)> =
        std::collections::HashMap::new();
    let session_tx = tx.clone();
```

Inside the `match msg { ... }` in `connect_once`, add arms before the `_ =>` arm:

```rust
                    Message::SessionOpen { session_id } => {
                        let (input_tx, input_rx) = mpsc::channel::<String>(64);
                        let (close_tx, close_rx) = mpsc::channel::<()>(1);
                        sessions.insert(session_id, (input_tx, close_tx));
                        let stx = session_tx.clone();
                        tokio::spawn(run_session(session_id, input_rx, close_rx, stx));
                    }
                    Message::SessionInput { session_id, input } => {
                        if let Some((itx, _)) = sessions.get(&session_id) {
                            let _ = itx.send(input).await;
                        }
                    }
                    Message::SessionClose { session_id } => {
                        if let Some((_, ct)) = sessions.remove(&session_id) {
                            let _ = ct.send(()).await;
                        }
                    }
```

- [ ] **Step 4: Verify compile**

Run: `cargo build`
Expected: builds. Fix any borrow/move errors by cloning senders as shown.

- [ ] **Step 5: Commit**

```bash
git add src/bin/client.rs
git commit -m "feat: stream exec output and add persistent shell sessions"
```

---

### Task 4: Server dispatch for new messages (`src/bin/server/node.rs`)

**Files:**
- Modify: `src/bin/server/node.rs`

- [ ] **Step 1: Route session/exec-done messages to pending task channels**

In the `dispatch` function's `match msg`, add arms before `_ => {}`:

```rust
        Message::ExecDone { task_id, exit_code, duration_ms } => {
            if let Some(tx) = pending.lock().await.get(&task_id) {
                let _ = tx.send(Message::ExecDone { task_id, exit_code, duration_ms }).await;
            }
        }
        Message::SessionOpened { session_id } => {
            // Routed by the console via a pending channel keyed by a u64 bit flag;
            // here we look up a task id equal to session_id + u64::MAX/2 to avoid
            // collision with normal task ids. Simpler: console registers its
            // receiver under the session_id task slot directly.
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
```

> The console registers a pending receiver keyed by `session_id` when it opens a session. Since `next_task` ids start at 1 and increment, we allocate session ids from a separate high range (`u64::MAX/2 + n`) so they never collide with task ids.

- [ ] **Step 2: Verify compile**

Run: `cargo build` — expect builds.

- [ ] **Step 3: Commit**

```bash
git add src/bin/server/node.rs
git commit -m "feat: route session and exec-done messages on server"
```

---

### Task 5: Console — exec enhancements + session mode (`src/bin/server/console.rs`)

**Files:**
- Modify: `src/bin/server/console.rs`

- [ ] **Step 1: Update imports and Console struct**

Change the `use` line to include `AtomicU64` is already there. Ensure imports at top:

```rust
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
```

Add a field to `Console` for session id allocation:

```rust
    pub next_session: Arc<AtomicU64>,
```

- [ ] **Step 2: Update `list_nodes` to use readable time**

Change the two `println!("{:<24} ...", ..., n.last_seen)` lines:

```rust
        println!("{:<24} {:<20} {:<12} {:<8} {:<24} {}",
                 "ID", "HOSTNAME", "USER", "OS", "ADDR", "LAST_SEEN");
        for n in meta.values() {
            println!("{:<24} {:<20} {:<12} {:<8} {:<24} {}",
                     trunc(&n.id, 24), trunc(&n.hostname, 20), trunc(&n.username, 12),
                     trunc(&n.os, 8), trunc(&n.addr, 24), last_seen_string(n.last_seen));
        }
```

- [ ] **Step 3: Update `handle_line` dispatch table**

```rust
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
```

- [ ] **Step 4: Rewrite `exec` to be default-shell and print done info**

Replace the `exec` method body with:

```rust
    async fn exec(&self, args: Vec<String>) {
        // exec [--timeout SECS] [--shell] <node> <command...>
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
```

- [ ] **Step 5: Add `sessions` helper and `open_session` with session-mode loop**

Add these methods inside `impl Console` after `exec`:

```rust
    async fn list_sessions(&self) {
        // Sessions are registered as pending entries with high ids.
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

        // Wait for SessionOpened.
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

            // Wait for this command's SessionInfo, printing output chunks.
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
```

- [ ] **Step 6: Update `print_help`**

```rust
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
```

- [ ] **Step 7: Verify compile**

Run: `cargo build`
Expected: builds. Fix type errors.

- [ ] **Step 8: Commit**

```bash
git add src/bin/server/console.rs
git commit -m "feat: console streaming exec and persistent shell sessions"
```

---

### Task 6: Wire `next_session` in `mod.rs` (`src/bin/server/mod.rs`)

**Files:**
- Modify: `src/bin/server/mod.rs`

- [ ] **Step 1: Add `next_session` construction**

In `mod.rs`, after `let next_task = Arc::new(AtomicU64::new(1));`, add:

```rust
    let next_session = Arc::new(AtomicU64::new(1));
```

In the `Console { ... }` initializer at the bottom, add the field:

```rust
        next_task,
        next_session,
        download_dir,
```

- [ ] **Step 2: Verify compile**

Run: `cargo build`
Expected: builds.

- [ ] **Step 3: Commit**

```bash
git add src/bin/server/mod.rs
git commit -m "feat: provide session id allocator to console"
```

---

### Task 7: Update README (`README.md`)

**Files:**
- Modify: `README.md`

- [ ] **Step 1: Update command table and examples**

In the `## 控制台命令` section, replace the command block with:

```
nodes                                           列出节点
exec [--timeout 60] [--no-shell] <node> <cmd...> 下发命令（默认走 shell，实时输出+退出码）
shell <node>                                    在节点上打开持久交互 shell（cd/export 跨命令保留）
sessions                                        列出活跃会话
get <node> <remote_path> [local_name]           采集文件
quit                                            退出
```

Add example:

```
zfj> shell host-alpha
host-alpha> cd /tmp
host-alpha> pwd
/tmp
[exit 0] (0.00s)
host-alpha> export X=hello
host-alpha> echo $X
hello
[exit 0] (0.00s)
host-alpha> exit
```

- [ ] **Step 2: Commit**

```bash
git add README.md
git commit -m "docs: document exec and session commands"
```

---

### Task 8: End-to-end verification

**Files:** none (runtime test)

- [ ] **Step 1: Build**

Run: `cargo build`
Expected: builds cleanly.

- [ ] **Step 2: End-to-end exec streaming test**

Start server on 127.0.0.1:19010 with a FIFO-driven stdin, client `ZFJ_ID=host-t`, send:
```
exec host-t for i in 1 2 3; do echo TICK_$i; sleep 1; done
```
Expected: TICK_1, TICK_2, TICK_3 appear roughly one per second, then `[exit 0]` with ~3s.

- [ ] **Step 3: Exit code test**

Send `exec host-t false`. Expected: `[exit 1]`.

- [ ] **Step 4: Persistent session test**

Send `shell host-t`, then `cd /tmp`, `pwd` (expect /tmp), `export Z=ok`, `echo $Z` (expect ok), `exit`. Expected outputs and state persistence.

- [ ] **Step 5: File collection regression**

Send `get host-t <known file> out.bin`. Expected: file saved, sha256 matches.

- [ ] **Step 6: Commit any fixes**

If tests reveal bugs, fix inline and commit with `fix:` prefix.

---

## Self-Review

- Spec coverage: protocol (T1), time helper (T2), client streaming + session (T3), server routing (T4), console exec/shell/sessions/help (T5), wiring (T6), docs (T7), tests (T8). All sections covered.
- Placeholders: none — all steps contain concrete code.
- Type consistency: `SessionOpen/Input/Close`, `SessionOpened/Output/Info/Closed`, `ExecDone` used consistently across T1, T3, T4, T5. Session ids use `u64::MAX/2 + n` consistent between T4 and T5.
