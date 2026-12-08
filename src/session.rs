// Minimal in-memory session manager. The tool interface (start / read /
// write / kill, session ids of the form `s<N>`) follows upstream fastsh
// src/session.rs at commit 57e79e390f929c9c7e908726b9a6d6493b14c919
// (MIT, Copyright (c) 2026 fastsh contributors — see LICENSE-MIT-upstream),
// but this is an independent, reduced implementation: upstream additionally
// supports wait_for (regex / port:<N>) readiness, root fencing and capped
// initial output, which are deferred beyond Phase 0.1. See PORTING.md.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::os::unix::process::CommandExt;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

struct Session {
    child: Child,
    stdin: Option<ChildStdin>,
    buffer: Arc<Mutex<Vec<u8>>>,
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

    pub fn start(&self, cmd: &str, cwd: Option<&str>) -> Result<String, String> {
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
                truncated,
            },
        );
        Ok(format!("session {id} started (pid {pid})"))
    }

    pub fn read(&self, id: &str, wait_ms: Option<u64>) -> Result<String, String> {
        // Optional brief wait for output to arrive.
        if let Some(w) = wait_ms {
            std::thread::sleep(std::time::Duration::from_millis(w.min(10_000)));
        }
        let mut map = self.sessions.lock().unwrap();
        let s = map
            .get_mut(id)
            .ok_or_else(|| format!("unknown session '{id}'"))?;
        // Peek without reaping: the zombie leader keeps its PGID reserved,
        // so a later kill() cannot hit a reused process group
        // (fact-check round 1, finding 1).
        let exited = crate::runner::peek_exit(s.child.id()).is_some();
        // Drain the buffer AND snapshot/reset the truncation flag under
        // the same lock: reader threads can only drop bytes while holding
        // this mutex, so the flag can never describe a later batch
        // (fact-check 0.1.2 round 1).
        let (mut data, was_truncated) = {
            let mut b = s.buffer.lock().unwrap();
            let d = String::from_utf8_lossy(&b).into_owned();
            b.clear();
            let t = s.truncated.swap(false, Ordering::SeqCst);
            (d, t)
        };
        if was_truncated {
            if !data.is_empty() && !data.ends_with('\n') {
                data.push('\n');
            }
            data.push_str(&format!(
                "[output truncated: session buffer hit the {}-byte capture cap; excess bytes were dropped]",
                crate::runner::MAX_CAPTURE_BYTES
            ));
        }
        if exited {
            if !data.is_empty() && !data.ends_with('\n') {
                data.push('\n');
            }
            Ok(format!("{data}[session {id} exited]"))
        } else {
            Ok(data)
        }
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
        let out = m.read(id, None).unwrap();
        assert!(out.contains("hello session"), "got: {out}");
        assert!(m.kill(id).unwrap().contains("killed"));
        assert!(m.read(id, None).is_err());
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
        let out = m.read(id, None).unwrap();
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
        let out2 = m.read(id, None).unwrap();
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
}
