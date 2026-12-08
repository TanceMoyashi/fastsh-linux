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
    stdin: Arc<Mutex<Option<ChildStdin>>>,
    buffer: Arc<Mutex<Vec<u8>>>,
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
        let stdin = Arc::new(Mutex::new(child.stdin.take()));
        let buffer = Arc::new(Mutex::new(Vec::<u8>::new()));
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
                std::thread::spawn(move || {
                    let mut chunk = [0u8; 4096];
                    loop {
                        match s.read(&mut chunk) {
                            Ok(0) => break,
                            Ok(n) => buf.lock().unwrap().extend_from_slice(&chunk[..n]),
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
        let data = {
            let mut b = s.buffer.lock().unwrap();
            let d = String::from_utf8_lossy(&b).into_owned();
            b.clear();
            d
        };
        if exited {
            Ok(format!("{data}[session {id} exited]"))
        } else {
            Ok(data)
        }
    }

    pub fn write(&self, id: &str, input: &str) -> Result<String, String> {
        // The actual write runs on a helper thread with a timeout: a child
        // that never reads its stdin must not stall the single-threaded MCP
        // server (fact-check rounds 1-2, finding 12). The stdin handle is
        // shared, so a blocked helper thread does not lock out later calls
        // (including kill).
        let stdin = {
            let map = self.sessions.lock().unwrap();
            let s = map
                .get(id)
                .ok_or_else(|| format!("unknown session '{id}'"))?;
            s.stdin.clone()
        };
        let (tx, rx) = std::sync::mpsc::channel();
        let data = input.as_bytes().to_vec();
        std::thread::spawn(move || {
            let result = (|| -> Result<(), String> {
                let mut guard = stdin.lock().unwrap();
                match guard.as_mut() {
                    Some(w) => w
                        .write_all(&data)
                        .and_then(|_| w.flush())
                        .map_err(|e| format!("write failed: {e}")),
                    None => Err("session stdin closed".to_string()),
                }
            })();
            let _ = tx.send(result);
        });
        match rx.recv_timeout(std::time::Duration::from_millis(3_000)) {
            Ok(Ok(())) => Ok(String::new()),
            Ok(Err(e)) => Err(e),
            Err(_) => {
                Ok("[stdin busy: child is not reading; write timed out after 3000ms]".to_string())
            }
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
}
