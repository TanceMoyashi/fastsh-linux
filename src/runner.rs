// Original implementation for Linux (Apache-2.0). No upstream code is copied
// in this file. The *concept* — returning as soon as the main process exits
// instead of waiting for orphaned pipes — is ported from upstream fastsh
// src/runner_win.rs (Win32 Job Objects + 150 ms orphan-pipe close), but the
// mechanism is Unix-specific: a new session / process group per command,
// and a SIGKILL to the whole process group once the grace period expires.
// See PORTING.md.

use std::io::Read;
use std::os::unix::process::CommandExt;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc::{channel, Receiver, RecvTimeoutError};
use std::time::{Duration, Instant};

/// Default per-command timeout. Upstream leaves timeout unset for `run`
/// (its stall protection is the pipe-close); as a safety net for unattended
/// agent use this port defaults to 60 s. `timeout_ms = Some(0)` disables it.
pub const DEFAULT_TIMEOUT_MS: u64 = 60_000;

/// Grace period after the main process exits before pipes still held open
/// by grandchildren are cut by killing the process group. Matches the
/// upstream default of 150 ms.
pub const DEFAULT_ORPHAN_GRACE_MS: u64 = 150;

#[derive(Debug, Clone)]
pub struct RunOutput {
    pub stdout: String,
    pub stderr: String,
    /// Process exit code; -1 when killed / timed out / unknown.
    pub exit_code: i32,
    pub elapsed_ms: u64,
    pub timed_out: bool,
    /// True when output was cut short because a grandchild held a pipe open
    /// past the grace period and the process group was killed.
    pub orphan_pipe_cut: bool,
}

fn kill_process_group(pid: u32, sig: i32) {
    // Negative pid targets the whole process group. The child was made a
    // group leader via setsid in pre_exec, so pgid == pid.
    unsafe {
        libc::kill(-(pid as i32), sig);
    }
}

fn spawn_reader<R: Read + Send + 'static>(mut src: R) -> Receiver<Vec<u8>> {
    let (tx, rx) = channel();
    std::thread::spawn(move || {
        let mut buf = Vec::new();
        let mut chunk = [0u8; 8192];
        loop {
            match src.read(&mut chunk) {
                Ok(0) => break,
                Ok(n) => buf.extend_from_slice(&chunk[..n]),
                Err(_) => break,
            }
        }
        let _ = tx.send(buf);
    });
    rx
}

/// Wait for both reader channels; returns (stdout, stderr, cut).
/// If `grace` elapses first, returns whatever arrived with cut=true.
fn collect(
    out_rx: Receiver<Vec<u8>>,
    err_rx: Receiver<Vec<u8>>,
    grace: Duration,
) -> (Vec<u8>, Vec<u8>, bool) {
    let deadline = Instant::now() + grace;
    let mut out: Option<Vec<u8>> = None;
    let mut err: Option<Vec<u8>> = None;
    while out.is_none() || err.is_none() {
        let now = Instant::now();
        if now >= deadline {
            return (out.unwrap_or_default(), err.unwrap_or_default(), true);
        }
        let wait = deadline - now;
        // Poll the outstanding channel with the remaining time budget.
        if out.is_none() {
            match out_rx.recv_timeout(wait.min(Duration::from_millis(10))) {
                Ok(v) => out = Some(v),
                Err(RecvTimeoutError::Timeout) => continue,
                Err(RecvTimeoutError::Disconnected) => out = Some(Vec::new()),
            }
        }
        if err.is_none() {
            match err_rx.recv_timeout(Duration::from_millis(1)) {
                Ok(v) => err = Some(v),
                Err(RecvTimeoutError::Timeout) => continue,
                Err(RecvTimeoutError::Disconnected) => err = Some(Vec::new()),
            }
        }
    }
    (out.unwrap_or_default(), err.unwrap_or_default(), false)
}

pub struct RunnerOpts {
    pub timeout_ms: Option<u64>,
    pub orphan_grace_ms: u64,
    pub cwd: Option<String>,
}

impl Default for RunnerOpts {
    fn default() -> Self {
        Self {
            timeout_ms: None,
            orphan_grace_ms: DEFAULT_ORPHAN_GRACE_MS,
            cwd: None,
        }
    }
}

/// Run `cmd` via `/bin/sh -c` in its own session/process group.
pub fn run_command(cmd: &str, opts: &RunnerOpts) -> std::io::Result<RunOutput> {
    let t0 = Instant::now();
    let timeout_ms = opts.timeout_ms.unwrap_or(DEFAULT_TIMEOUT_MS);
    let mut command = Command::new("/bin/sh");
    command
        .arg("-c")
        .arg(cmd)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let Some(cwd) = &opts.cwd {
        command.current_dir(cwd);
    }
    unsafe {
        command.pre_exec(|| {
            if libc::setsid() == -1 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    let mut child: Child = command.spawn()?;
    let pid = child.id();
    let out_rx = spawn_reader(child.stdout.take().expect("piped stdout"));
    let err_rx = spawn_reader(child.stderr.take().expect("piped stderr"));

    // Wait for exit, enforcing the timeout.
    let mut timed_out = false;
    let status = loop {
        match child.try_wait()? {
            Some(s) => break Some(s),
            None => {
                if timeout_ms > 0 && t0.elapsed() >= Duration::from_millis(timeout_ms) {
                    timed_out = true;
                    kill_process_group(pid, libc::SIGTERM);
                    std::thread::sleep(Duration::from_millis(50));
                    kill_process_group(pid, libc::SIGKILL);
                    break child.wait().ok();
                }
                std::thread::sleep(Duration::from_millis(2));
            }
        }
    };
    let exit_code = status.and_then(|s| s.code()).unwrap_or(-1);

    // The main process has exited. Readers finish at EOF — unless a
    // grandchild inherited a pipe. Give it the grace period, then kill
    // the whole process group and keep whatever was collected.
    let (out_b, err_b, mut cut) =
        collect(out_rx, err_rx, Duration::from_millis(opts.orphan_grace_ms));
    if cut {
        kill_process_group(pid, libc::SIGKILL);
    }
    if timed_out {
        cut = false; // already reported via timed_out
    }
    Ok(RunOutput {
        stdout: String::from_utf8_lossy(&out_b).into_owned(),
        stderr: String::from_utf8_lossy(&err_b).into_owned(),
        exit_code,
        elapsed_ms: t0.elapsed().as_millis() as u64,
        timed_out,
        orphan_pipe_cut: cut,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn opts() -> RunnerOpts {
        RunnerOpts {
            timeout_ms: Some(5_000),
            ..Default::default()
        }
    }

    #[test]
    fn simple_echo_and_exit_code() {
        let out = run_command("echo hello; exit 3", &opts()).unwrap();
        assert_eq!(out.stdout, "hello\n");
        assert_eq!(out.exit_code, 3);
        assert!(!out.timed_out);
        assert!(!out.orphan_pipe_cut);
    }

    #[test]
    fn stderr_is_captured_separately() {
        let out = run_command("echo out; echo err >&2", &opts()).unwrap();
        assert_eq!(out.stdout, "out\n");
        assert_eq!(out.stderr, "err\n");
    }

    #[test]
    fn timeout_kills_long_command() {
        let o = RunnerOpts {
            timeout_ms: Some(200),
            ..Default::default()
        };
        let t0 = Instant::now();
        let out = run_command("sleep 30", &o).unwrap();
        assert!(out.timed_out);
        assert!(
            t0.elapsed() < Duration::from_secs(5),
            "took {:?}",
            t0.elapsed()
        );
    }

    #[test]
    fn orphan_pipe_is_cut_after_grace() {
        // Main shell exits immediately, but the backgrounded sleep inherits
        // stdout and would keep the pipe open for 30 s without the cut.
        let t0 = Instant::now();
        let out = run_command("echo hi; sleep 30 >&2 &", &opts()).unwrap();
        // note: >&2 sends sleep's (empty) output to stderr; use stdout case too
        assert_eq!(out.stdout, "hi\n");
        assert!(
            t0.elapsed() < Duration::from_secs(5),
            "took {:?}",
            t0.elapsed()
        );
        let t0 = Instant::now();
        let out2 = run_command("echo hi2; sleep 30 &", &opts()).unwrap();
        assert_eq!(out2.stdout, "hi2\n");
        assert!(
            out2.orphan_pipe_cut,
            "expected orphan pipe cut, got {out2:?}"
        );
        assert!(
            t0.elapsed() < Duration::from_secs(5),
            "took {:?}",
            t0.elapsed()
        );
    }
}
