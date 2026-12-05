//! Windows-specific support: hide the process, register autostart, and log to
//! a file. Everything here is a no-op or cfg-guarded so the cross-platform
//! build keeps working.

use std::path::PathBuf;

/// Absolute path to the current executable, used for the autostart registry
/// value and for locating the log file.
pub fn exe_path() -> PathBuf {
    std::env::current_exe().unwrap_or_else(|_| PathBuf::from("client.exe"))
}

/// Directory containing the executable (the autostart entry uses an absolute
/// path so it works regardless of the startup working directory).
pub fn exe_dir() -> PathBuf {
    exe_path().parent().map(|p| p.to_path_buf()).unwrap_or_default()
}

/// Run a hidden `reg` command. Returns success/failure.
fn run_reg(args: &[&str]) -> bool {
    let mut cmd = std::process::Command::new("reg");
    cmd.args(args);
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        cmd.creation_flags(CREATE_NO_WINDOW);
    }
    cmd.status().map(|s| s.success()).unwrap_or(false)
}

const RUN_KEY: &str = r"HKCU\Software\Microsoft\Windows\CurrentVersion\Run";
const RUN_VALUE: &str = "ZfjRemoteClient";

/// Register autostart for the current user (HKCU\...\Run). No admin needed.
/// Returns true if the value is present afterwards.
pub fn install_autostart() -> bool {
    let exe = exe_path();
    let data = format!("\"{}\"", exe.to_string_lossy());
    run_reg(&["add", RUN_KEY, "/v", RUN_VALUE, "/t", "REG_SZ", "/d", &data, "/f"])
}

/// Remove the autostart entry. Returns true if it no longer exists.
pub fn uninstall_autostart() -> bool {
    run_reg(&["delete", RUN_KEY, "/v", RUN_VALUE, "/f"]) || !is_autostart_installed()
}

/// Whether the autostart value already exists.
pub fn is_autostart_installed() -> bool {
    let mut cmd = std::process::Command::new("reg");
    cmd.args(["query", RUN_KEY, "/v", RUN_VALUE]);
    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        cmd.creation_flags(CREATE_NO_WINDOW);
    }
    cmd.output().map(|o| o.status.success()).unwrap_or(false)
}

/// Hide the executable file itself (best-effort; requires write access).
pub fn hide_executable() {
    #[cfg(windows)]
    unsafe {
        use std::os::windows::ffi::OsStrExt;
        let path = exe_path();
        let wide: Vec<u16> = path
            .as_os_str()
            .encode_wide()
            .chain(std::iter::once(0))
            .collect();
        unsafe extern "system" {
            fn SetFileAttributesW(name: *const u16, attrs: u32) -> i32;
        }
        const FILE_ATTRIBUTE_HIDDEN: u32 = 0x2;
        let _ = SetFileAttributesW(wide.as_ptr(), FILE_ATTRIBUTE_HIDDEN);
    }
}

/// Hide the console window of the current process (no-op off Windows). Called
/// on normal startup so the client runs without a visible window, while still
/// keeping stdout alive for the install/uninstall/help subcommands.
#[allow(dead_code)]
pub fn hide_console() {
    #[cfg(windows)]
    unsafe {
        unsafe extern "system" {
            fn GetConsoleWindow() -> *mut core::ffi::c_void;
            fn ShowWindow(hwnd: *mut core::ffi::c_void, ncmdshow: i32) -> i32;
        }
        const SW_HIDE: i32 = 0;
        let hwnd = GetConsoleWindow();
        if !hwnd.is_null() {
            let _ = ShowWindow(hwnd, SW_HIDE);
        }
    }
}

/// Path of the log file next to the executable.
pub fn log_path() -> PathBuf {
    exe_dir().join("client.log")
}

/// Append one line to the log file (a hidden Windows process has no console).
pub fn log_line(msg: &str) {
    use std::io::Write;
    if let Ok(mut f) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(log_path())
    {
        let _ = writeln!(f, "{msg}");
    }
}
