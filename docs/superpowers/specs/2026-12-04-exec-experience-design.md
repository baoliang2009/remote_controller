# 服务端命令执行体验改进 — 设计文档

日期：2026-12-04
状态：已批准

## 目标

改进服务端命令执行的体验，聚焦两点：

1. **实时输出 + 退出码**：长命令输出实时回传，结束时显示退出码与耗时。
2. **持久交互会话**：为节点维护一个常驻 shell，`cd`/`export` 等状态跨命令保留（真·常驻 shell，非状态快照模拟）。

不实现：输出分色、Ctrl-C 中断远端进程（协议预留 `SessionClose`，但本次不暴露中断操作）。

## 协议扩展（src/lib.rs）

新增消息：

```rust
// server -> client
SessionOpen { session_id: u64 }
SessionInput { session_id: u64, input: String }
SessionClose { session_id: u64 }

// client -> server
SessionOpened { session_id: u64 }
SessionOutput { session_id: u64, chunk: String, eof: bool }
SessionInfo { session_id: u64, exit_code: i32, duration_ms: u64 }
SessionClosed { session_id: u64 }
```

一次性 `Exec` 的回传 `ExecOutput` 增加结束时的元信息消息：

```rust
// client -> server
ExecDone { task_id: u64, exit_code: i32, duration_ms: u64 }
```

## 客户端（src/bin/client.rs）

### 一次性 exec 增强

- 用 `Command::spawn()` 替代 `.output().await`，拿子进程句柄。
- 流式读取合并后的 stdout/stderr，按帧回传 `ExecOutput { eof: false }`。
- 进程结束后回传 `ExecDone { exit_code, duration_ms }`，再回传 `eof: true` 的 `ExecOutput`。
- 用 `Instant` 计时。

### 持久会话

- 收到 `SessionOpen` → `tokio::spawn` 一个常驻 shell 任务：
  - Unix：`sh`（非交互，避免提示符干扰），Windows：`cmd`。
  - 启动 `stdin`(piped)、`stdout`(piped)、`stderr`(piped)，用 `bufread::split(b'\n')` 逐行读输出。
- 收到 `SessionInput { input }`：
  - 生成随机标记串（如 `__ZFJ_<random>_<session_id>_DONE`）。
  - 向 shell stdin 写入：`input` + `\n` + `printf '<marker>:%s\n' "$?"` + `\n`（Unix）；Windows 用 `echo <marker>:%errorlevel%`。
  - 记录 `Instant` 开始时间。
- 输出读取任务逐行解析：
  - 普通行 → `SessionOutput { eof: false }` 实时回传。
  - 含标记的行 → 解析退出码，回传 `SessionInfo { exit_code, duration_ms }`，本条命令结束。
- 收到 `SessionClose` → 关闭 shell stdin，回传 `SessionClosed`。
- 同一节点可开多个会话，用 `session_id` 区分。

### 标记注入防护

标记含随机串，每条命令唯一；解析时按「行首 + 标记 + `:` + 整数」严格匹配，降低误判概率。

## 服务端（console.rs）

### exec 命令增强

`exec [--timeout S] [--shell] <node> <cmd...>`：

- 默认 `--shell` 行为：Unix 下用 `sh -c <整条命令字符串>`，命令原样传递，不再因空格被拆分。保留 `--timeout`。
- 实时打印每个 `ExecOutput` chunk。
- 收到 `ExecDone` 打印 `[exit N] (X.XXs)` 状态行。
- 超时仍支持，打印 timed out。

### shell 命令（持久会话）

- `shell <node>`：向节点发 `SessionOpen`，等待 `SessionOpened` 后进入「会话模式」。
- 会话模式下：
  - 每行输入作为 `SessionInput` 发往该会话，**原样传递**（不再 shell_split 拆分）。
  - 实时打印 `SessionOutput`。
  - 收到 `SessionInfo` 打印 `[exit N] (X.XXs)` 状态行。
  - 输入 `exit` / `quit` → 发 `SessionClose`，退出会话模式回到主控制台。
  - 输入 `help` 显示会话内帮助。
- 主控制台新增 `sessions`：列出当前活跃会话（session_id + node）。
- 主控制台 `help` 更新。

### 节点元数据展示

`nodes` 的 `last_seen` 由裸 unix 秒数改为可读的相对/绝对时间（HH:MM:SS 或 Ns ago）。

## 数据流

```
操作员 -> exec:  控制台 -> Exec msg -> 客户端 spawn -> 流式 ExecOutput -> 控制台实时打印
                                                   -> ExecDone -> 打印退出码/耗时
操作员 -> shell: 控制台 -> SessionOpen -> 客户端常驻 shell -> SessionOpened
                 每行 -> SessionInput -> shell stdin -> shell stdout/stderr 逐行
                                                   -> SessionOutput (实时) / SessionInfo (结束)
                 exit -> SessionClose -> SessionClosed
```

## 错误处理

- 节点不在线：打印提示，不进入会话。
- shell 进程意外退出：回传 `SessionClosed`，服务端会话模式自动退出并提示。
- 标记解析失败：继续作为普通输出处理，不终止会话。
- 命令超时（exec）：保留现有 timeout 机制。

## 测试计划

1. `cargo build` + `cargo test` 通过。
2. 端到端：
   - `exec --shell host 'for i in 1 2 3; do echo $i; sleep 1; done'`：每秒输出一行，结束显示 `[exit 0]` 与约 3s 耗时。
   - `exec host false`：显示 `[exit 1]`。
   - `shell host` → `cd /tmp` → `pwd` → 显示 `/tmp`；`export X=hello` → `echo $X` → 显示 `hello`；`exit` 回到主控制台。
   - `sessions` 列出会话；`nodes` 时间可读。
   - `get` 文件采集回归测试（确认未受影响）。

## 文件清单

- `src/lib.rs`：协议消息扩展
- `src/bin/client.rs`：exec 流式化 + 会话实现
- `src/bin/server/node.rs`：会话/ExecDone 消息分发、时间展示辅助
- `src/bin/server/console.rs`：exec 增强、shell 会话模式、help、sessions
- `README.md`：更新命令文档
