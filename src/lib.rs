//! Shared wire protocol between the server and reverse-connecting clients.
//!
//! Framing: every message is a 4-byte big-endian length prefix followed by a
//! JSON payload. File contents travel as base64 inside `Chunk` messages so the
//! same framing can be used for the whole protocol.

use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// Maximum accepted frame size (16 MiB). A single file chunk stays well below
/// this; command output frames are bounded by the client as well.
pub const MAX_FRAME_SIZE: usize = 16 * 1024 * 1024;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum Message {
    // ---- client -> server -------------------------------------------------
    Register {
        id: String,
        hostname: String,
        username: String,
        os: String,
    },
    ExecOutput {
        task_id: u64,
        chunk: String,
        eof: bool,
    },
    Chunk {
        task_id: u64,
        /// 1-based chunk index (resets for each file in a directory transfer).
        index: u64,
        data: String,
        /// Relative path of the file this chunk belongs to. Empty for a
        /// single-file transfer.
        rel_path: String,
    },
    FileDone {
        task_id: u64,
        sha256: String,
        size: u64,
        /// Relative path of the completed file. Empty for single-file transfer.
        rel_path: String,
    },
    /// Sent at the start of a directory transfer, before any Chunk.
    DirStarted { task_id: u64 },
    /// Sent after all files in a directory transfer have been streamed.
    DirDone {
        task_id: u64,
        file_count: u64,
        total_size: u64,
    },
    Error {
        task_id: u64,
        message: String,
    },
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

    // ---- server -> client -------------------------------------------------
    Ping,
    Pong,
    Exec {
        task_id: u64,
        /// When true the client runs the command with `sh -c` / `cmd /C`
        /// instead of passing argv directly.
        shell: bool,
        argv: Vec<String>,
    },
    GetFile {
        task_id: u64,
        path: String,
    },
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
}

/// Read one length-prefixed frame from a stream.
pub async fn read_message<R: AsyncRead + Unpin>(stream: &mut R) -> std::io::Result<Option<Message>> {
    let mut len_buf = [0u8; 4];
    match stream.read_exact(&mut len_buf).await {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e),
    }
    let len = u32::from_be_bytes(len_buf) as usize;
    if len == 0 || len > MAX_FRAME_SIZE {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("invalid frame length {len}"),
        ));
    }
    let mut buf = vec![0u8; len];
    stream.read_exact(&mut buf).await?;
    let msg = serde_json::from_slice(&buf).map_err(|e| {
        std::io::Error::new(std::io::ErrorKind::InvalidData, format!("bad json: {e}"))
    })?;
    Ok(Some(msg))
}

/// Write one length-prefixed frame to a stream.
pub async fn write_message<W: AsyncWrite + Unpin>(stream: &mut W, msg: &Message) -> std::io::Result<()> {
    let bytes = serde_json::to_vec(msg)
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
    if bytes.len() > MAX_FRAME_SIZE {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "frame too large",
        ));
    }
    let len = (bytes.len() as u32).to_be_bytes();
    stream.write_all(&len).await?;
    stream.write_all(&bytes).await?;
    stream.flush().await?;
    Ok(())
}
