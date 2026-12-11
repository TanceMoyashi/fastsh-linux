// Minimal in-memory session manager. The tool interface follows upstream
// fastsh src/session.rs at commit 57e79e390f929c9c7e908726b9a6d6493b14c919
// (MIT, Copyright (c) 2026 fastsh contributors — see LICENSE-MIT-upstream).
// This implementation caps each output drain and retains unread bytes.
// See PORTING.md.

use regex::Regex;
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{Ipv4Addr, SocketAddr, TcpStream};
use std::os::unix::process::CommandExt;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const POLL_INTERVAL: Duration = Duration::from_millis(25);

pub enum WaitFor {
    Port(SocketAddr),
    Output(Regex),
}

impl WaitFor {
    pub fn parse(value: &str) -> Result<Self, String> {
        if let Some(port) = value.strip_prefix("port:") {
            let port = port
                .parse::<u16>()
                .map_err(|_| format!("invalid port in wait_for '{value}'"))?;
            if port == 0 {
                return Err("invalid port 0 in wait_for".into());
            }
            Ok(Self::Port(SocketAddr::from((Ipv4Addr::LOCALHOST, port))))
        } else {
            Regex::new(value)
                .map(Self::Output)
                .map_err(|e| format!("invalid wait_for regex '{value}': {e}"))
        }
    }
}

fn append_line(data: &mut String, line: &str) {
    if !data.is_empty() && !data.ends_with('\n') {
        data.push('\n');
    }
    data.push_str(line);
}

struct Session {
    child: Child,
    stdin: Option<ChildStdin>,
    buffer: Arc<Mutex<Vec<u8>>>,
    readers: Arc<AtomicUsize>,
    /// Set by the reader threads when buffered (not-yet-read) output hit
    /// crate::runner::MAX_CAPTURE_BYTES and bytes were dropped
    /// (audit 2026-12-08, Medium: capture had no memory bound). Readers
    /// keep draining the pipes; the process is not killed.
    truncated: Arc<std::sync::atomic::AtomicBool>,
}

pub struct SessionManager {
    sessions: Mutex<HashMap<String, Session>>,
    next_id: AtomicU64,
}

impl Default for SessionManager {
    fn default() -> Self {
        Self::new()
    }
}

impl SessionManager {
    pub fn new() -> Self {
        Self {
            sessions: Mutex::new(HashMap::new()),
            next_id: AtomicU64::new(1),
        }
    }

    #[cfg(test)]
    fn start(&self, cmd: &str, cwd: Option<&str>) -> Result<String, String> {
        self.start_with_wait(cmd, cwd, None, None, usize::MAX)
    }

    pub fn start_with_wait(
        &self,
        cmd: &str,
        cwd: Option<&str>,
        condition: Option<&WaitFor>,
        timeout_ms: Option<u64>,
        output_cap: usize,
    ) -> Result<String, String> {
        let (id, pid) = self.spawn(cmd, cwd)?;
        let mut message = format!("session {id} started (pid {pid})");
        if let Some(condition) = condition {
            let output = self.wait_for(&id, condition, timeout_ms, output_cap)?;
            if !output.is_empty() {
                append_line(&mut message, &output);
            }
        }
        Ok(message)
    }

    fn spawn(&self, cmd: &str, cwd: Option<&str>) -> Result<(String, u32), String> {
        let mut command = Command::new("/bin/sh");
        command
            .arg("-c")
            .arg(cmd)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        if let Some(c) = cwd {
            command.current_dir(c);
        }
        unsafe {
            command.pre_exec(|| {
                if libc::setsid() == -1 {
                    return Err(std::io::Error::last_os_error());
                }
                Ok(())
            });
        }
        let mut child = command.spawn().map_err(|e| format!("spawn failed: {e}"))?;
        let pid = child.id();
        // stdin is put into non-blocking mode (checked): session writes
        // then never block the MCP server, and no helper threads or locks
        // are held across a write (fact-check round 3, NEW-3).
        let stdin = match child.stdin.take() {
            Some(w) => {
                use std::os::unix::io::AsRawFd;
                let ok = unsafe {
                    let flags = libc::fcntl(w.as_raw_fd(), libc::F_GETFL);
                    flags >= 0
                        && libc::fcntl(w.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) >= 0
                };
                if !ok {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err("failed to set non-blocking stdin for session".to_string());
                }
                Some(w)
            }
            None => None,
        };
        let buffer = Arc::new(Mutex::new(Vec::<u8>::new()));
        let truncated = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let readers = Arc::new(AtomicUsize::new(0));
        for src in [
            child
                .stdout
                .take()
                .map(|s| Box::new(s) as Box<dyn Read + Send>),
            child
                .stderr
                .take()
                .map(|s| Box::new(s) as Box<dyn Read + Send>),
        ] {
            if let Some(mut s) = src {
                let buf = buffer.clone();
                let trunc = truncated.clone();
                let readers = readers.clone();
                readers.fetch_add(1, Ordering::Relaxed);
                std::thread::spawn(move || {
                    let mut chunk = [0u8; 4096];
                    loop {
                        match s.read(&mut chunk) {
                            Ok(0) => break,
                            Ok(n) => {
                                let mut b = buf.lock().unwrap();
                                let room = crate::runner::MAX_CAPTURE_BYTES
                                    .saturating_sub(b.len());
                                let take = room.min(n);
                                if take < n {
                                    trunc.store(true, Ordering::SeqCst);
                                }
                                if take > 0 {
                                    b.extend_from_slice(&chunk[..take]);
                                }
                            }
                            Err(_) => break,
                        }
                    }
                    readers.fetch_sub(1, Ordering::Release);
                });
            }
        }
        let id = format!("s{}", self.next_id.fetch_add(1, Ordering::Relaxed));
        self.sessions.lock().unwrap().insert(
            id.clone(),
            Session {
                child,
                stdin,
                buffer,
                readers,
                truncated,
            },
        );
        Ok((id, pid))
    }

    pub fn read(
        &self,
        id: &str,
        wait_ms: Option<u64>,
        output_cap: usize,
    ) -> Result<String, String> {
        // Optional brief wait for output to arrive.
        if let Some(w) = wait_ms {
            std::thread::sleep(std::time::Duration::from_millis(w.min(10_000)));
        }
        self.drain(id, false, output_cap).map(|(data, _)| data)
    }

    pub fn wait_for(
        &self,
        id: &str,
        condition: &WaitFor,
        timeout_ms: Option<u64>,
        output_cap: usize,
    ) -> Result<String, String> {
        let cap = timeout_ms.unwrap_or(10_000).min(30_000);
        let deadline = Instant::now() + Duration::from_millis(cap);
        let buffer = {
            let map = self.sessions.lock().unwrap();
            let s = map
                .get(id)
                .ok_or_else(|| format!("unknown session '{id}'"))?;
            s.buffer.clone()
        };
        let timed_out = loop {
            let exited = {
                let map = self.sessions.lock().unwrap();
                let s = map
                    .get(id)
                    .ok_or_else(|| format!("unknown session '{id}'"))?;
                crate::runner::peek_exit(s.child.id()).is_some()
            };
            if exited {
                break false;
            }
            let probe_start = Instant::now();
            let matched = match condition {
                WaitFor::Output(regex) => {
                    let snapshot = buffer.lock().unwrap().clone();
                    regex.is_match(&String::from_utf8_lossy(&snapshot))
                }
                WaitFor::Port(addr) => {
                    let remaining = deadline.saturating_duration_since(probe_start);
                    TcpStream::connect_timeout(
                        addr,
                        remaining.min(POLL_INTERVAL).max(Duration::from_millis(1)),
                    )
                    .is_ok()
                }
            };
            if matched {
                break false;
            }
            let now = Instant::now();
            if now >= deadline {
                break true;
            }
            std::thread::sleep(
                (probe_start + POLL_INTERVAL)
                    .min(deadline)
                    .saturating_duration_since(now),
            );
        };
        let (mut output, exited) = self.drain(id, true, output_cap)?;
        if timed_out && !exited {
            append_line(
                &mut output,
                &format!("[wait_for timed out after {cap}ms — session still running]"),
            );
        }
        Ok(output)
    }

    fn drain(
        &self,
        id: &str,
        wait_for_readers: bool,
        output_cap: usize,
    ) -> Result<(String, bool), String> {
        let map = self.sessions.lock().unwrap();
        let s = map
            .get(id)
            .ok_or_else(|| format!("unknown session '{id}'"))?;
        // Peek without reaping so the zombie leader keeps its PGID reserved.
        let exited = crate::runner::peek_exit(s.child.id()).is_some();
        if exited && wait_for_readers {
            // An inherited pipe can stay open after the session leader exits.
            let grace_deadline = Instant::now() + Duration::from_millis(150);
            while s.readers.load(Ordering::Acquire) != 0 {
                let remaining = grace_deadline.saturating_duration_since(Instant::now());
                if remaining.is_zero() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(2).min(remaining));
            }
        }
        // Drain the buffer AND snapshot/reset the truncation flag under
        // the same lock: reader threads can only drop bytes while holding
        // this mutex, so the flag can never describe a later batch
        // (fact-check 0.1.2 round 1).
        let (mut data, was_truncated, remaining) = {
            let mut b = s.buffer.lock().unwrap();
            let mut data = String::new();
            let mut consumed = 0;
            // Look ahead far enough to recognize a character crossing the cap.
            let end = b.len().min(output_cap.saturating_add(3));
            for chunk in b[..end].utf8_chunks() {
                let valid = chunk.valid();
                let keep = crate::digest::floor_char_boundary(valid, output_cap - data.len());
                data.push_str(&valid[..keep]);
                consumed += keep;
                if keep < valid.len() {
                    break;
                }
                if !chunk.invalid().is_empty() {
                    if output_cap - data.len() < '�'.len_utf8() {
                        break;
                    }
                    data.push('�');
                    consumed += chunk.invalid().len();
                }
            }
            b.drain(..consumed);
            let t = s.truncated.swap(false, Ordering::SeqCst);
            (data, t, b.len())
        };
        if remaining > 0 {
            append_line(
                &mut data,
                &format!(
                "[output truncated at {output_cap}B response cap; {remaining}B remain buffered]"
            ),
            );
        }
        if was_truncated {
            append_line(&mut data, &format!(
                "[output truncated: session buffer hit the {}-byte capture cap; excess bytes were dropped]",
                crate::runner::MAX_CAPTURE_BYTES
            ));
        }
        if exited {
            append_line(&mut data, &format!("[session {id} exited]"));
        }
        Ok((data, exited))
    }

    pub fn list(&self) -> String {
        let started = Instant::now();
        let map = self.sessions.lock().unwrap();
        let mut sessions: Vec<_> = map.iter().collect();
        sessions.sort_by_key(|(id, _)| id[1..].parse::<u64>().unwrap());
        let mut output = String::new();
        if sessions.is_empty() {
            output.push_str("no active sessions");
        }
        for (id, session) in &sessions {
            let pid = session.child.id();
            let status = match crate::runner::peek_exit(pid) {
                Some(code) => format!("exited {code}"),
                None => "running".into(),
            };
            let buffered = session.buffer.lock().unwrap().len();
            append_line(
                &mut output,
                &format!("{id} · pid {pid} · {status} · buffered {buffered}B"),
            );
        }
        let n = sessions.len();
        let unit = if n == 1 { "session" } else { "sessions" };
        append_line(
            &mut output,
            &format!("[{}ms · {n} {unit}]", started.elapsed().as_millis()),
        );
        output
    }

    pub fn write(&self, id: &str, input: &str) -> Result<String, String> {
        let mut map = self.sessions.lock().unwrap();
        let s = map
            .get_mut(id)
            .ok_or_else(|| format!("unknown session '{id}'"))?;
        match &mut s.stdin {
            Some(w) => {
                // Non-blocking fd: write what fits; on WouldBlock report how
                // many bytes were accepted instead of stalling (NEW-3).
                let bytes = input.as_bytes();
                let mut written = 0usize;
                while written < bytes.len() {
                    match w.write(&bytes[written..]) {
                        Ok(0) => break,
                        Ok(n) => written += n,
                        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                            return Ok(format!(
                                "[stdin busy: wrote {written}/{} bytes; child is not reading]",
                                bytes.len()
                            ));
                        }
                        Err(e) => return Err(format!("write failed: {e}")),
                    }
                }
                let _ = w.flush();
                Ok(String::new())
            }
            None => Err("session stdin closed".to_string()),
        }
    }

    /// Kill every live session (used when the MCP transport hits EOF).
    pub fn kill_all(&self) {
        let ids: Vec<String> = self.sessions.lock().unwrap().keys().cloned().collect();
        for id in ids {
            let _ = self.kill(&id);
        }
    }

    pub fn kill(&self, id: &str) -> Result<String, String> {
        let mut map = self.sessions.lock().unwrap();
        let mut s = map
            .remove(id)
            .ok_or_else(|| format!("unknown session '{id}'"))?;
        let pid = s.child.id();
        unsafe {
            libc::kill(-(pid as i32), libc::SIGKILL);
        }
        let _ = s.child.kill();
        let _ = s.child.wait();
        Ok(format!("session {id} killed"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn start_read_write_kill_roundtrip() {
        let m = SessionManager::new();
        let msg = m.start("cat", None).unwrap();
        assert!(msg.contains("started"), "{msg}");
        let id = "s1";
        m.write(id, "hello session\n").unwrap();
        std::thread::sleep(std::time::Duration::from_millis(200));
        let out = m.read(id, None, usize::MAX).unwrap();
        assert!(out.contains("hello session"), "got: {out}");
        assert!(m.kill(id).unwrap().contains("killed"));
        assert!(m.read(id, None, usize::MAX).is_err());
    }

    #[test]
    fn response_cap_preserves_unread_utf8_output() {
        let sessions = SessionManager::new();
        sessions.start("printf 'abéxyz'", None).unwrap();
        let condition = WaitFor::parse("xyz").unwrap();
        let first = sessions.wait_for("s1", &condition, None, 3).unwrap();
        assert_eq!(first.lines().next(), Some("ab"));
        assert!(
            first.contains("3B response cap; 5B remain buffered"),
            "{first}"
        );

        let second = sessions.read("s1", None, 5).unwrap();
        assert_eq!(second.lines().next(), Some("éxyz"));
        assert!(!second.contains("remain buffered"), "{second}");
        sessions.kill("s1").unwrap();
    }

    #[test]
    fn buffer_cap_drops_excess_and_marks_truncation() {
        let m = SessionManager::new();
        // ~34 MB without reading in between: over the 32 MB buffer cap.
        m.start(
            "head -c 34000000 /dev/zero | tr '\\0' 'b'; echo SESSION_DONE",
            None,
        )
        .unwrap();
        let id = "s1";
        // Do not read while producing: the buffer must fill to the cap and
        // the excess (~2 MB) must be dropped by the reader threads. Only
        // then drain once and check the bound and the marker.
        std::thread::sleep(std::time::Duration::from_secs(3));
        let out = m.read(id, None, usize::MAX).unwrap();
        assert!(
            out.len() <= crate::runner::MAX_CAPTURE_BYTES + 4096,
            "buffer must stay bounded, got {} bytes",
            out.len()
        );
        assert_eq!(
            out.matches("[output truncated:").count(),
            1,
            "marker must appear exactly once in the first read"
        );
        // The producer has finished by now: the exit must be reported, and
        // the truncation marker must not repeat on a later read.
        let out2 = m.read(id, None, usize::MAX).unwrap();
        assert!(
            out.contains("[session s1 exited]") || out2.contains("[session s1 exited]"),
            "producer completion not reported: {out2:.100}"
        );
        assert!(
            !out2.contains("[output truncated:"),
            "marker must be reported once, got: {out2:.100}"
        );
        let _ = m.kill(id);
    }
    fn call(manager: &SessionManager, args: serde_json::Value) -> (String, bool) {
        crate::call_tool(
            manager,
            "session",
            &args,
            crate::digest::DEFAULT_BATCH_MAX_OUTPUT_BYTES,
        )
        .unwrap()
    }

    #[test]
    fn start_waits_for_delayed_banner_and_drains_it() {
        let m = SessionManager::new();
        let (out, failed) = call(
            &m,
            serde_json::json!({
                "action": "start",
                "cmd": "sleep 0.05; echo ready-banner; exec cat",
                "wait_for": "ready-[a-z]+",
                "timeout_ms": 2000
            }),
        );
        let listed = m.list();
        let remainder = m.read("s1", None, usize::MAX);
        m.kill_all();
        assert!(!failed, "{out}");
        assert!(out.starts_with("session s1 started (pid "), "{out}");
        assert!(out.ends_with("\nready-banner\n"), "{out}");
        assert!(listed.contains(" · running · buffered 0B"), "{listed}");
        assert_eq!(remainder.unwrap(), "");
    }

    #[test]
    fn start_wait_timeout_leaves_session_running() {
        let m = SessionManager::new();
        let (out, failed) = call(
            &m,
            serde_json::json!({
                "action": "start", "cmd": "exec cat",
                "wait_for": "never", "timeout_ms": 40
            }),
        );
        let listed = m.list();
        m.kill_all();
        assert!(!failed, "{out}");
        assert!(
            out.ends_with("\n[wait_for timed out after 40ms — session still running]"),
            "{out}"
        );
        assert!(listed.contains(" · running · "), "{listed}");
    }

    #[test]
    fn waits_for_local_tcp_listener() {
        let m = SessionManager::new();
        // Let the kernel choose the port, then have the child report it after listen().
        let (started, failed) = call(
            &m,
            serde_json::json!({
                "action": "start",
                "cmd": r#"exec python3 -u -c 'import socket, sys; s = socket.socket(); s.bind(("127.0.0.1", 0)); s.listen(); print("port:%d" % s.getsockname()[1]); sys.stdin.read()'"#,
                "wait_for": "(?m)^port:[0-9]+\n",
                "timeout_ms": 2000
            }),
        );
        let port = started.lines().find(|line| line.starts_with("port:"));
        let result = port.map(|port| {
            call(
                &m,
                serde_json::json!({
                    "action": "read", "id": "s1", "wait_for": port, "timeout_ms": 500
                }),
            )
        });
        m.kill_all();
        assert!(!failed, "{started}");
        assert_eq!(result, Some((String::new(), false)), "{started}");
    }

    #[test]
    fn invalid_readiness_does_not_register_a_session() {
        let m = SessionManager::new();
        for (value, prefix) in [
            ("[", "invalid wait_for regex '[':"),
            ("port:nope", "invalid port in wait_for 'port:nope'"),
            ("port:0", "invalid port 0 in wait_for"),
        ] {
            let (out, failed) = call(
                &m,
                serde_json::json!({
                    "action": "start", "cmd": "exec cat", "wait_for": value
                }),
            );
            assert!(failed && out.starts_with(prefix), "{out}");
        }
        let (listed, failed) = call(&m, serde_json::json!({"action": "list"}));
        m.kill_all();
        assert!(
            !failed && listed.starts_with("no active sessions\n"),
            "{listed}"
        );
    }

    #[test]
    fn list_sorts_session_ids_numerically() {
        let m = SessionManager::new();
        for _ in 0..10 {
            m.start("exec cat", None).unwrap();
        }
        let listed = m.list();
        m.kill_all();

        let rows: Vec<_> = listed.lines().collect();
        assert_eq!(rows.len(), 11, "{listed}");
        for (index, row) in rows[..10].iter().enumerate() {
            assert!(row.starts_with(&format!("s{} · pid ", index + 1)), "{row}");
        }
    }

    #[test]
    fn list_reports_sorted_ids_and_exit_status() {
        let m = SessionManager::new();
        let empty = m.list();
        m.start("read line; echo goodbye", None).unwrap();
        m.start("exec cat", None).unwrap();
        let running = m.list();
        let (out, failed) = call(
            &m,
            serde_json::json!({
                "action": "write", "id": "s1", "input": "finish\n",
                "wait_for": "never", "timeout_ms": 2000
            }),
        );
        let exited = m.list();
        m.kill_all();
        assert!(empty.starts_with("no active sessions\n"), "{empty}");
        assert!(empty.ends_with(" · 0 sessions]"), "{empty}");
        let rows: Vec<_> = running.lines().collect();
        assert_eq!(rows.len(), 3, "{running}");
        for (row, id) in rows[..2].iter().zip(["s1", "s2"]) {
            assert!(row.starts_with(&format!("{id} · pid ")), "{row}");
            assert!(row.ends_with(" · running · buffered 0B"), "{row}");
        }
        assert!(!failed, "{out}");
        assert_eq!(out, "goodbye\n[session s1 exited]");
        assert!(
            exited
                .lines()
                .next()
                .unwrap()
                .ends_with(" · exited 0 · buffered 0B"),
            "{exited}"
        );
    }
}
