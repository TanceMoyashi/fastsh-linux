// Original implementation for Linux (Apache-2.0). No upstream code is copied
// in this file. The *concept* — returning as soon as the main process exits
// instead of waiting for orphaned pipes — is ported from upstream fastsh
// src/runner_win.rs (Win32 Job Objects + 150 ms orphan-pipe close), but the
// mechanism is Unix-specific: a new session / process group per command,
// and a SIGKILL to the whole process group once the grace period expires.
// See PORTING.md.
//
// Safety notes (fact-check round 1):
// - The leader's exit is observed with waitid(..., WNOWAIT), so the leader
//   stays a zombie — and its PID/PGID cannot be reused — until after the
//   final process-group signal has been sent. Only then is it reaped.
// - Pipe readers stream into shared buffers incrementally, so bytes already
//   read are retained even when the orphan-pipe cut fires.

use std::io::Read;
use std::os::unix::process::CommandExt;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// Default per-command timeout. Upstream leaves timeout unset for `run`
/// (its stall protection is the pipe-close); as a safety net for unattended
/// agent use this port defaults to 60 s. `timeout_ms = Some(0)` disables it.
pub const DEFAULT_TIMEOUT_MS: u64 = 60_000;

/// Grace period after the main process exits before pipes still held open
/// by grandchildren are cut by killing the process group. Matches the
/// upstream default of 150 ms.
pub const DEFAULT_ORPHAN_GRACE_MS: u64 = 150;

/// Exit code reported for a timed-out command (mirrors GNU timeout).
pub const TIMEOUT_EXIT_CODE: i32 = 124;

/// Hard cap on captured output, stdout + stderr combined (audit
/// 2026-12-08, Medium: capture had no memory bound). Readers keep draining
/// the pipes past the cap — excess bytes are dropped, not back-pressured —
/// so the command is never blocked or killed by the cap; the result is
/// flagged with `output_truncated` instead.
pub const MAX_CAPTURE_BYTES: usize = 32 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct RunOutput {
    pub stdout: String,
    pub stderr: String,
    /// Process exit code; -1 when killed / unknown. For a timed-out command
    /// this is the leader's actual code; callers should use
    /// `effective_exit_code()`.
    pub exit_code: i32,
    pub elapsed_ms: u64,
    pub timed_out: bool,
    /// True when output was cut short because a grandchild held a pipe open
    /// past the grace period and the process group was killed.
    pub orphan_pipe_cut: bool,
    /// True when captured output hit MAX_CAPTURE_BYTES and excess bytes
    /// were dropped (the process itself was left running).
    pub output_truncated: bool,
}

impl RunOutput {
    pub fn effective_exit_code(&self) -> i32 {
        if self.timed_out {
            TIMEOUT_EXIT_CODE
        } else {
            self.exit_code
        }
    }
}

fn kill_process_group(pid: u32, sig: i32) {
    // Negative pid targets the whole process group. The child was made a
    // group leader via setsid in pre_exec, so pgid == pid. The leader is
    // kept unreaped (zombie) until after the last group signal, so this
    // PGID cannot have been reused by an unrelated group.
    unsafe {
        libc::kill(-(pid as i32), sig);
    }
}

/// Observe (without reaping) whether `pid` has exited, via
/// waitid(WEXITED | WNOHANG | WNOWAIT). Returns Some(exit_code) if exited.
pub(crate) fn peek_exit(pid: u32) -> Option<i32> {
    unsafe {
        let mut info: libc::siginfo_t = std::mem::zeroed();
        let r = libc::waitid(
            libc::P_PID,
            pid as libc::id_t,
            &mut info,
            libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
        );
        if r != 0 {
            return None;
        }
        if info.si_pid() == 0 {
            return None; // WNOHANG: no state change
        }
        // si_status() is the exit status for CLD_EXITED, or the signal
        // number for CLD_KILLED / CLD_DUMPED.
        if info.si_code == libc::CLD_EXITED {
            Some(info.si_status())
        } else {
            Some(-1)
        }
    }
}

struct PipeSink {
    buf: Mutex<Vec<u8>>,
    done: AtomicBool,
    /// Combined captured bytes across both sinks (the cap budget).
    total: Arc<AtomicUsize>,
    /// Set when any byte had to be dropped because of the cap.
    truncated: Arc<AtomicBool>,
}

impl PipeSink {
    fn new(total: Arc<AtomicUsize>, truncated: Arc<AtomicBool>) -> Self {
        Self {
            buf: Mutex::new(Vec::new()),
            done: AtomicBool::new(false),
            total,
            truncated,
        }
    }

    /// Append as much of `bytes` as the remaining combined budget allows.
    /// Always consumes the input (the reader keeps draining the pipe);
    /// excess bytes are dropped and recorded in `truncated`.
    fn push(&self, bytes: &[u8]) {
        let mut cur = self.total.load(Ordering::SeqCst);
        let take = loop {
            let room = MAX_CAPTURE_BYTES.saturating_sub(cur);
            let take = room.min(bytes.len());
            if take == 0 {
                break 0;
            }
            match self.total.compare_exchange(
                cur,
                cur + take,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => break take,
                Err(actual) => cur = actual,
            }
        };
        if take < bytes.len() {
            self.truncated.store(true, Ordering::SeqCst);
        }
        if take > 0 {
            self.buf.lock().unwrap().extend_from_slice(&bytes[..take]);
        }
    }
}

fn spawn_reader_into<R: Read + Send + 'static>(mut src: R, sink: Arc<PipeSink>) {
    let builder = std::thread::Builder::new();
    let thread_sink = sink.clone();
    let spawned = builder.spawn(move || {
        let sink = thread_sink;
        let mut chunk = [0u8; 8192];
        loop {
            match src.read(&mut chunk) {
                Ok(0) => break,
                Ok(n) => sink.push(&chunk[..n]),
                Err(_) => break,
            }
        }
        sink.done.store(true, Ordering::SeqCst);
    });
    if spawned.is_err() {
        // Thread creation failed: mark done so callers do not wait forever.
        // (Bytes from this stream will be missing; this only happens under
        // OS resource exhaustion.)
        sink.done.store(true, Ordering::SeqCst);
    }
}

pub struct RunnerOpts {
    pub timeout_ms: Option<u64>,
    pub orphan_grace_ms: u64,
    pub cwd: Option<String>,
    pub env: Vec<(String, String)>,
}

impl Default for RunnerOpts {
    fn default() -> Self {
        Self {
            timeout_ms: None,
            orphan_grace_ms: DEFAULT_ORPHAN_GRACE_MS,
            cwd: None,
            env: Vec::new(),
        }
    }
}

/// Run `cmd` via `/bin/sh -c` in its own session/process group.
pub fn run_command(cmd: &str, opts: &RunnerOpts) -> std::io::Result<RunOutput> {
    run_command_with_stdout(cmd, opts).map(|(out, _)| out)
}

pub fn run_command_with_stdout(
    cmd: &str,
    opts: &RunnerOpts,
) -> std::io::Result<(RunOutput, Vec<u8>)> {
    let t0 = Instant::now();
    let timeout_ms = opts.timeout_ms.unwrap_or(DEFAULT_TIMEOUT_MS);
    let mut command = Command::new("/bin/sh");
    command
        .arg("-c")
        .arg(cmd)
        .envs(opts.env.iter().map(|(key, value)| (key, value)))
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
    let capture_total = Arc::new(AtomicUsize::new(0));
    let capture_truncated = Arc::new(AtomicBool::new(false));
    let out_sink = Arc::new(PipeSink::new(
        capture_total.clone(),
        capture_truncated.clone(),
    ));
    let err_sink = Arc::new(PipeSink::new(capture_total, capture_truncated.clone()));
    spawn_reader_into(child.stdout.take().expect("piped stdout"), out_sink.clone());
    spawn_reader_into(child.stderr.take().expect("piped stderr"), err_sink.clone());

    // Wait for exit WITHOUT reaping (WNOWAIT), enforcing the timeout.
    let mut timed_out = false;
    let mut exit_observed = false;
    let exit_code = loop {
        if let Some(code) = peek_exit(pid) {
            exit_observed = true;
            break code;
        }
        if timeout_ms > 0 && t0.elapsed() >= Duration::from_millis(timeout_ms) {
            timed_out = true;
            kill_process_group(pid, libc::SIGTERM);
            // Brief TERM grace, still without reaping.
            let term_deadline = Instant::now() + Duration::from_millis(50);
            let mut code = None;
            while Instant::now() < term_deadline {
                if let Some(c) = peek_exit(pid) {
                    code = Some(c);
                    exit_observed = true;
                    break;
                }
                std::thread::sleep(Duration::from_millis(2));
            }
            if code.is_none() {
                kill_process_group(pid, libc::SIGKILL);
                // SIGKILL guarantees exit; wait (bounded by the kernel) for
                // the state change, still WNOWAIT.
                let kill_deadline = Instant::now() + Duration::from_secs(5);
                while Instant::now() < kill_deadline {
                    if let Some(c) = peek_exit(pid) {
                        code = Some(c);
                        exit_observed = true;
                        break;
                    }
                    std::thread::sleep(Duration::from_millis(2));
                }
            }
            break code.unwrap_or(-1);
        }
        std::thread::sleep(Duration::from_millis(2));
    };

    // The leader has exited but is still a zombie, so its PGID is reserved.
    // Readers finish at EOF — unless a grandchild inherited a pipe. Give
    // them the grace period; bytes already read stay in the sinks either way.
    let deadline = Instant::now() + Duration::from_millis(opts.orphan_grace_ms);
    let mut cut = false;
    while !(out_sink.done.load(Ordering::SeqCst) && err_sink.done.load(Ordering::SeqCst)) {
        if Instant::now() >= deadline {
            cut = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(2));
    }
    if cut || timed_out {
        // Final group signal, sent while the leader is still unreaped.
        // On timeout this runs even when the leader exited during the TERM
        // grace, so descendants that ignored SIGTERM do not survive
        // (fact-check round 2, finding 3).
        kill_process_group(pid, libc::SIGKILL);
    }
    // Now it is safe to reap the leader — but only when its exit was
    // actually observed; otherwise wait() could block.
    if exit_observed {
        let _ = child.wait();
    }

    let stdout_bytes = std::mem::take(&mut *out_sink.buf.lock().unwrap());
    let stdout = String::from_utf8_lossy(&stdout_bytes).into_owned();
    let stderr = String::from_utf8_lossy(&err_sink.buf.lock().unwrap()).into_owned();
    Ok((
        RunOutput {
            stdout,
            stderr,
            exit_code,
            elapsed_ms: t0.elapsed().as_millis() as u64,
            timed_out,
            orphan_pipe_cut: cut && !timed_out,
            output_truncated: capture_truncated.load(Ordering::SeqCst),
        },
        stdout_bytes,
    ))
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
        assert_eq!(out.effective_exit_code(), 3);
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
    fn timeout_kills_long_command_and_reports_124() {
        let o = RunnerOpts {
            timeout_ms: Some(200),
            ..Default::default()
        };
        let t0 = Instant::now();
        let out = run_command("sleep 30", &o).unwrap();
        assert!(out.timed_out);
        assert_eq!(out.effective_exit_code(), TIMEOUT_EXIT_CODE);
        assert!(
            t0.elapsed() < Duration::from_secs(5),
            "took {:?}",
            t0.elapsed()
        );
    }

    #[test]
    fn timeout_even_if_shell_traps_term_and_exits_zero() {
        let o = RunnerOpts {
            timeout_ms: Some(200),
            ..Default::default()
        };
        let out = run_command("trap 'exit 0' TERM; sleep 30", &o).unwrap();
        assert!(out.timed_out, "{out:?}");
        assert_eq!(out.effective_exit_code(), TIMEOUT_EXIT_CODE);
    }

    #[test]
    fn capture_cap_drops_excess_and_flags_truncation() {
        let o = RunnerOpts {
            timeout_ms: Some(20_000),
            ..Default::default()
        };
        let t0 = Instant::now();
        // ~34 MB on stdout: over the 32 MB combined cap.
        let out = run_command("head -c 34000000 /dev/zero | tr '\\0' 'a'", &o).unwrap();
        assert_eq!(out.exit_code, 0, "cap must not kill the command: {out:?}");
        assert!(out.output_truncated, "expected truncation flag: {out:?}");
        assert_eq!(
            out.stdout.len(),
            MAX_CAPTURE_BYTES,
            "readers drain to EOF, so exactly the cap is retained"
        );
        assert!(
            t0.elapsed() < Duration::from_secs(15),
            "reader must keep draining, took {:?}",
            t0.elapsed()
        );
    }

    #[test]
    fn capture_cap_is_combined_across_stdout_and_stderr() {
        let o = RunnerOpts {
            timeout_ms: Some(20_000),
            ..Default::default()
        };
        // ~20 MB on each stream concurrently: 40 MB total over the cap.
        let out = run_command(
            "{ head -c 20000000 /dev/zero | tr '\\0' 'a'; } & { head -c 20000000 /dev/zero | tr '\\0' 'b' >&2; } & wait",
            &o,
        )
        .unwrap();
        assert_eq!(out.exit_code, 0, "{out:?}");
        assert!(out.output_truncated, "{out:?}");
        assert_eq!(
            out.stdout.len() + out.stderr.len(),
            MAX_CAPTURE_BYTES,
            "combined retained bytes must equal the cap (stdout {}, stderr {})",
            out.stdout.len(),
            out.stderr.len()
        );
    }

    #[test]
    fn small_output_is_not_flagged_truncated() {
        let out = run_command("echo tiny", &opts()).unwrap();
        assert!(!out.output_truncated);
    }

    #[test]
    fn orphan_pipe_is_cut_after_grace_and_bytes_are_kept() {
        let t0 = Instant::now();
        let out = run_command("echo hi2; sleep 30 &", &opts()).unwrap();
        assert_eq!(
            out.stdout, "hi2\n",
            "bytes read before the cut must be kept: {out:?}"
        );
        assert!(out.orphan_pipe_cut, "expected orphan pipe cut, got {out:?}");
        assert!(
            t0.elapsed() < Duration::from_secs(5),
            "took {:?}",
            t0.elapsed()
        );
    }
}
