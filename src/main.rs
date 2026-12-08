// CLI + MCP (stdio JSON-RPC) entry point.
// The MCP tool surface — exactly three tools: `run`, `run_batch`, `session`,
// with no anyOf/oneOf in any schema — is a code port of the interface defined
// by upstream fastsh src/main.rs at commit
// 57e79e390f929c9c7e908726b9a6d6493b14c919 (MIT, Copyright (c) 2026 fastsh
// contributors; see LICENSE-MIT-upstream and PORTING.md). The transport is an
// independent implementation written directly on serde/serde_json instead of
// the rmcp crate (rationale recorded in PORTING.md).

mod digest;
mod runner;
mod session;

use digest::{DEFAULT_BATCH_MAX_OUTPUT_BYTES, DEFAULT_RUN_MAX_OUTPUT_BYTES};
use runner::{run_command, RunnerOpts};
use serde_json::{json, Value};
use session::SessionManager;
use std::io::{BufRead, Write};
use std::sync::Arc;

fn combined_output(out: &runner::RunOutput) -> String {
    let mut s = String::new();
    s.push_str(&out.stdout);
    if !out.stderr.is_empty() {
        if !s.is_empty() && !s.ends_with('\n') {
            s.push('\n');
        }
        s.push_str("[stderr]\n");
        s.push_str(&out.stderr);
    }
    s
}

fn footer(out: &runner::RunOutput) -> String {
    let mut f = format!(
        "[{}ms · exit {}]",
        out.elapsed_ms,
        out.effective_exit_code()
    );
    if out.timed_out {
        f.push_str(" [timed out — process group killed]");
    } else if out.orphan_pipe_cut {
        f.push_str(" [orphan pipe cut after grace period]");
    }
    if out.output_truncated {
        f.push_str(&format!(
            " [output truncated at {}B capture cap]",
            runner::MAX_CAPTURE_BYTES
        ));
    }
    f
}

/// Run once and return (raw combined text, effective exit code, footer,
/// capture-truncated flag).
/// Presentation (digest / budget) is applied by callers so that batch mode
/// can spill the *complete* combined transcript (fact-check round 1, #8).
fn run_raw(
    cmd: &str,
    cwd: Option<&str>,
    timeout_ms: Option<u64>,
) -> (String, i32, String, bool) {
    let opts = RunnerOpts {
        timeout_ms,
        cwd: cwd.map(|s| s.to_string()),
        ..Default::default()
    };
    match run_command(cmd, &opts) {
        Ok(out) => {
            let raw = combined_output(&out);
            let foot = footer(&out);
            let truncated = out.output_truncated;
            (raw, out.effective_exit_code(), foot, truncated)
        }
        Err(e) => (format!("run failed: {e}"), 1, "[error]".to_string(), false),
    }
}

fn do_run(
    cmd: &str,
    cwd: Option<&str>,
    timeout_ms: Option<u64>,
    budget: usize,
    compact: bool,
) -> (String, i32) {
    let (raw, code, foot, _) = run_raw(cmd, cwd, timeout_ms);
    // Reserve room for the status footer inside the byte budget (#9).
    // If the footer alone eats the whole budget, return just the footer
    // (a zero body budget would otherwise mean "unlimited").
    if budget > 0 && budget <= foot.len() + 1 {
        return (foot, code);
    }
    let body_budget = if budget == 0 {
        0
    } else {
        budget.saturating_sub(foot.len() + 1)
    };
    let (mut rendered, _, _) = digest::format_output(&raw, body_budget, compact);
    if !rendered.is_empty() && !rendered.ends_with('\n') {
        rendered.push('\n');
    }
    rendered.push_str(&foot);
    (rendered, code)
}

fn do_batch(
    cmds: &[String],
    cwd: Option<&str>,
    timeout_ms: Option<u64>,
    budget: usize,
    compact: bool,
) -> (String, bool) {
    // Simple parallel execution in bounded waves (Phase 0.1; upstream's DAG
    // scheduling is Phase 0.2 — see PORTING.md). Concurrency is capped so a
    // huge batch cannot exhaust thread resources (#11).
    const MAX_PARALLEL: usize = 16;
    let mut combined = String::new();
    let mut any_fail = false;
    let mut any_truncated = false;
    let mut idx = 0usize;
    for wave in cmds.chunks(MAX_PARALLEL) {
        let mut handles = Vec::new();
        for cmd in wave {
            let cmd = cmd.clone();
            let cwd = cwd.map(|s| s.to_string());
            handles.push(std::thread::spawn(move || {
                run_raw(&cmd, cwd.as_deref(), timeout_ms)
            }));
        }
        for h in handles {
            idx += 1;
            match h.join() {
                Ok((raw, code, foot, truncated)) => {
                    if code != 0 {
                        any_fail = true;
                    }
                    if truncated {
                        any_truncated = true;
                    }
                    let body = raw.trim_end_matches('\n');
                    combined.push_str(&format!("=== job {idx} ===\n{body}\n{foot}\n"));
                }
                Err(_) => {
                    any_fail = true;
                    combined.push_str(&format!("=== job {idx} ===\n[thread panicked]\n"));
                }
            }
        }
    }
    let (mut rendered, _, _) = digest::format_output(combined.trim_end(), budget, compact);
    // The per-job footers live inside the digested text and can be cut by
    // distillation; repeat the capture-cap notice outside it so it cannot
    // be hidden (fact-check 0.1.2 round 1).
    if any_truncated {
        if !rendered.is_empty() && !rendered.ends_with('\n') {
            rendered.push('\n');
        }
        rendered.push_str(&format!(
            "[output truncated at {}B capture cap in at least one job]",
            runner::MAX_CAPTURE_BYTES
        ));
    }
    (rendered, any_fail)
}

fn do_session(
    sessions: &SessionManager,
    action: &str,
    id: Option<&str>,
    cmd: Option<&str>,
    cwd: Option<&str>,
    input: Option<&str>,
    wait_ms: Option<u64>,
) -> Result<String, String> {
    match action {
        "start" => {
            let cmd = cmd.ok_or("session start requires `cmd`")?;
            sessions.start(cmd, cwd)
        }
        "read" => {
            let id = id.ok_or("session read requires `id`")?;
            sessions.read(id, wait_ms)
        }
        "write" => {
            let id = id.ok_or("session write requires `id`")?;
            let input = input.ok_or("session write requires `input`")?;
            let ack = sessions.write(id, input)?;
            let rest = sessions.read(id, wait_ms)?;
            Ok(format!("{ack}{rest}"))
        }
        "kill" => {
            let id = id.ok_or("session kill requires `id`")?;
            sessions.kill(id)
        }
        other => Err(format!(
            "unknown session action '{other}' (expected start, read, write, or kill)"
        )),
    }
}

fn doctor() -> String {
    let mut lines = Vec::new();
    lines.push(format!("fastsh-linux {}", env!("CARGO_PKG_VERSION")));
    // Shell spawn cost: 20 trivial runs, report median-ish (mean) elapsed.
    let mut total = 0u64;
    let n = 20;
    for _ in 0..n {
        if let Ok(out) = run_command("true", &RunnerOpts::default()) {
            total += out.elapsed_ms;
        }
    }
    lines.push(format!(
        "shell spawn: avg {}ms over {n} runs of `true` (includes process-group setup)",
        total / n.max(1)
    ));
    // Digest self-measurement on synthetic-but-representative log text.
    let mut sample = String::new();
    for i in 0..3000 {
        sample.push_str(&format!(
            "2026-01-01T00:00:00 INFO tick {i} all systems nominal\n"
        ));
    }
    sample.push_str("2026-01-01T01:00:00 ERROR sample failure line\n");
    let (rendered, raw, spill) =
        digest::format_output(&sample, DEFAULT_BATCH_MAX_OUTPUT_BYTES, false);
    let pct = if raw > 0 {
        100.0 * (1.0 - rendered.len() as f64 / raw as f64)
    } else {
        0.0
    };
    lines.push(format!(
        "digest self-test: {raw}B -> {}B ({pct:.1}% smaller), spill: {}",
        rendered.len(),
        if spill.is_some() { "yes" } else { "no" }
    ));
    lines.push(format!("cache dir: {}", digest::cache_dir().display()));
    lines.join("\n")
}

// ---------------------------------------------------------------------------
// MCP server (stdio JSON-RPC, hand-written on serde_json)
// ---------------------------------------------------------------------------

fn tool_schemas() -> Value {
    json!([
        {
            "name": "run",
            "description": "Run a single POSIX shell command on Linux via /bin/sh, with orphan-pipe protection and smart output distillation (large output is returned as a line-numbered structural map plus a spill-file reference).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "cmd": {"type": "string", "description": "Shell command string"},
                    "cwd": {"type": "string", "description": "Optional working directory"},
                    "timeout_ms": {"type": "integer", "description": "Optional timeout in milliseconds (0 disables; default 60000)"},
                    "compact": {"type": "boolean", "description": "Fold repetitive build/test chatter (default false)"},
                    "max_output_bytes": {"type": "integer", "description": "Max response bytes before distillation/spill (default 16384; 0 disables)"}
                },
                "required": ["cmd"]
            }
        },
        {
            "name": "run_batch",
            "description": "Run multiple independent commands in parallel and return all results together under one total byte budget (default 8800). DAG dependencies are not supported in this version.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "cmds": {"type": "array", "items": {"type": "string"}, "description": "Command strings sharing the top-level cwd"},
                    "cwd": {"type": "string", "description": "Optional working directory for all commands"},
                    "timeout_ms": {"type": "integer", "description": "Optional per-command timeout in milliseconds"},
                    "max_output_bytes": {"type": "integer", "description": "Total batch response byte cap (default 8800; 0 disables)"},
                    "compact": {"type": "boolean", "description": "Fold repetitive chatter (default false)"}
                },
                "required": ["cmds"]
            }
        },
        {
            "name": "session",
            "description": "Manage long-running background processes or REPL sessions (start, read, write, kill).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "action": {"type": "string", "description": "One of: start, read, write, kill"},
                    "id": {"type": "string", "description": "Session ID returned by start (required for read, write, kill)"},
                    "cmd": {"type": "string", "description": "Command to launch (required for start)"},
                    "cwd": {"type": "string", "description": "Optional working directory for start"},
                    "input": {"type": "string", "description": "Text to send to stdin (required for write)"},
                    "wait_ms": {"type": "integer", "description": "Optional wait for output on read/write (max 10000)"}
                },
                "required": ["action"]
            }
        }
    ])
}

/// On success returns (text, is_error). JSON-RPC level problems (unknown
/// tool, schema-invalid arguments) are returned as Err((code, message))
/// and become JSON-RPC errors, not tool results (#7).
fn call_tool(
    sessions: &SessionManager,
    name: &str,
    args: &Value,
) -> Result<(String, bool), (i64, String)> {
    let invalid = |msg: &str| Err((-32602, msg.to_string()));
    if !args.is_object() {
        return invalid("arguments must be an object");
    }
    let typed_str = |k: &str| -> Result<Option<&str>, (i64, String)> {
        match args.get(k) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::String(s)) => Ok(Some(s)),
            Some(_) => Err((-32602, format!("argument `{k}` must be a string"))),
        }
    };
    let typed_u64 = |k: &str| -> Result<Option<u64>, (i64, String)> {
        match args.get(k) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::Number(n)) => n.as_u64().map(Some).ok_or((
                -32602,
                format!("argument `{k}` must be a non-negative integer"),
            )),
            Some(_) => Err((-32602, format!("argument `{k}` must be an integer"))),
        }
    };
    let typed_bool = |k: &str| -> Result<bool, (i64, String)> {
        match args.get(k) {
            None | Some(Value::Null) => Ok(false),
            Some(Value::Bool(b)) => Ok(*b),
            Some(_) => Err((-32602, format!("argument `{k}` must be a boolean"))),
        }
    };
    match name {
        "run" => {
            let Some(cmd) = typed_str("cmd")? else {
                return invalid("run requires `cmd`");
            };
            let budget = typed_u64("max_output_bytes")?
                .map(|v| v as usize)
                .unwrap_or(DEFAULT_RUN_MAX_OUTPUT_BYTES);
            let (text, code) = do_run(
                cmd,
                typed_str("cwd")?,
                typed_u64("timeout_ms")?,
                budget,
                typed_bool("compact")?,
            );
            Ok((text, code != 0))
        }
        "run_batch" => {
            let arr = match args.get("cmds") {
                Some(Value::Array(a)) => a,
                _ => return invalid("run_batch requires `cmds` (array of strings)"),
            };
            let mut cmds: Vec<String> = Vec::new();
            for v in arr {
                match v.as_str() {
                    Some(s) => cmds.push(s.to_string()),
                    None => return invalid("`cmds` must contain only strings"),
                }
            }
            if cmds.is_empty() {
                return invalid("provide `cmds` (must not be empty)");
            }
            let budget = typed_u64("max_output_bytes")?
                .map(|v| v as usize)
                .unwrap_or(DEFAULT_BATCH_MAX_OUTPUT_BYTES);
            let (text, fail) = do_batch(
                &cmds,
                typed_str("cwd")?,
                typed_u64("timeout_ms")?,
                budget,
                typed_bool("compact")?,
            );
            Ok((text, fail))
        }
        "session" => {
            let Some(action) = typed_str("action")? else {
                return invalid("session requires `action`");
            };
            // Action-specific required fields are argument errors (-32602),
            // not tool-execution failures (#7).
            match action {
                "start" if typed_str("cmd")?.is_none() => {
                    return invalid("session start requires `cmd`")
                }
                "read" | "kill" if typed_str("id")?.is_none() => {
                    return invalid("session read/kill requires `id`")
                }
                "write" if typed_str("id")?.is_none() || typed_str("input")?.is_none() => {
                    return invalid("session write requires `id` and `input`")
                }
                _ => {}
            }
            match do_session(
                sessions,
                action,
                typed_str("id")?,
                typed_str("cmd")?,
                typed_str("cwd")?,
                typed_str("input")?,
                typed_u64("wait_ms")?,
            ) {
                Ok(t) => Ok((t, false)),
                Err(e) => Ok((e, true)),
            }
        }
        other => Err((-32602, format!("unknown tool '{other}'"))),
    }
}

fn run_mcp() {
    let sessions = Arc::new(SessionManager::new());
    let stdin = std::io::stdin();
    let mut reader = stdin.lock();
    let stdout = std::io::stdout();
    let supported_versions = ["2024-11-05", "2025-03-26"];
    let mut line = String::new();
    loop {
        line.clear();
        match reader.read_line(&mut line) {
            Ok(0) => break, // EOF
            Ok(_) => {}
            Err(_) => break,
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        // Parse errors are answered with id=null, code -32700 (#6).
        let req: Value = match serde_json::from_str(trimmed) {
            Ok(v) => v,
            Err(_) => {
                reply(
                    &stdout,
                    json!({"jsonrpc": "2.0", "id": null,
                           "error": {"code": -32700, "message": "parse error"}}),
                );
                continue;
            }
        };
        if !req.is_object() {
            reply(
                &stdout,
                json!({"jsonrpc": "2.0", "id": null,
                       "error": {"code": -32600, "message": "invalid request: not a JSON object"}}),
            );
            continue;
        }
        if req.get("id").is_some() && req.get("jsonrpc").and_then(|v| v.as_str()) != Some("2.0") {
            reply(
                &stdout,
                json!({"jsonrpc": "2.0", "id": req.get("id").cloned().unwrap_or(Value::Null),
                       "error": {"code": -32600, "message": "invalid request: jsonrpc must be \"2.0\""}}),
            );
            continue;
        }
        let is_notification = req.get("id").is_none();
        let method = req.get("method").and_then(|v| v.as_str());
        // Notifications are never answered and never invoke tools (#5).
        if is_notification {
            continue;
        }
        let id = req.get("id").cloned().unwrap_or(Value::Null);
        let Some(method) = method else {
            reply(
                &stdout,
                json!({"jsonrpc": "2.0", "id": id,
                       "error": {"code": -32600, "message": "invalid request: missing method"}}),
            );
            continue;
        };
        let response: Value = match method {
            "initialize" => {
                let requested = req
                    .pointer("/params/protocolVersion")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                // Negotiate: echo a version we actually support, else fall
                // back to the oldest supported one (#6).
                let proto = if supported_versions.contains(&requested) {
                    requested
                } else {
                    "2024-11-05"
                };
                json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "protocolVersion": proto,
                        "capabilities": {"tools": {}},
                        "serverInfo": {"name": "fastsh-linux", "version": env!("CARGO_PKG_VERSION")},
                        "instructions": "Linux port of fastsh. Prefer run_batch for independent commands. Large output is distilled to a line-numbered map; retrieve exact lines from the spill file with the CLI `get` subcommand."
                    }
                })
            }
            "ping" => json!({"jsonrpc": "2.0", "id": id, "result": {}}),
            "tools/list" => json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {"tools": tool_schemas()}
            }),
            "tools/call" => {
                let name = req
                    .pointer("/params/name")
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                let args = req
                    .pointer("/params/arguments")
                    .cloned()
                    .unwrap_or_else(|| json!({}));
                match call_tool(&sessions, name, &args) {
                    Ok((text, is_error)) => json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "content": [{"type": "text", "text": text}],
                            "isError": is_error
                        }
                    }),
                    Err((code, message)) => json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "error": {"code": code, "message": message}
                    }),
                }
            }
            _ => json!({
                "jsonrpc": "2.0",
                "id": id,
                "error": {"code": -32601, "message": format!("method not found: {method}")}
            }),
        };
        reply(&stdout, response);
    }
    // Transport EOF: do not leave managed sessions behind (#12).
    sessions.kill_all();
}

fn reply(stdout: &std::io::Stdout, resp: Value) {
    let mut out = stdout.lock();
    let _ = writeln!(out, "{}", serde_json::to_string(&resp).unwrap_or_default());
    let _ = out.flush();
}

// ---------------------------------------------------------------------------
// CLI
// ---------------------------------------------------------------------------

fn usage() -> &'static str {
    "fastsh-linux — Linux port of fastsh (MCP command runner with smart output distillation)\n\nUSAGE:\n  fastsh-linux                Start the MCP stdio server (same as `mcp`)\n  fastsh-linux mcp            Start the MCP stdio server\n  fastsh-linux run <cmd> [--cwd DIR] [--timeout-ms N] [--max-output-bytes N] [--compact]\n  fastsh-linux run_batch <cmd> [<cmd> ...] [--cwd DIR] [--timeout-ms N] [--max-output-bytes N]\n  fastsh-linux get <id> [--lines A-B | --find PAT | --section NAME]   (spill id only; paths are rejected)\n  fastsh-linux doctor         Quick self-measurement (shell spawn + digest)\n  fastsh-linux --version\n"
}

fn flag_value(args: &[String], name: &str) -> Option<String> {
    args.windows(2)
        .find(|w| w[0] == name)
        .map(|w| w[1].clone())
        .or_else(|| {
            args.iter()
                .find_map(|a| a.strip_prefix(&format!("{name}=")).map(|s| s.to_string()))
        })
}

fn main() {
    // args_os + lossy conversion: env::args() would panic on non-UTF-8 argv.
    let argv: Vec<String> = std::env::args_os()
        .skip(1)
        .map(|a| a.to_string_lossy().into_owned())
        .collect();
    if argv.is_empty() {
        run_mcp();
        return;
    }
    match argv[0].as_str() {
        "--version" | "-V" | "version" => {
            println!("fastsh-linux {}", env!("CARGO_PKG_VERSION"));
        }
        "--help" | "-h" | "help" => print!("{}", usage()),
        "mcp" => run_mcp(),
        "doctor" => println!("{}", doctor()),
        "run" => {
            let Some(cmd) = argv.get(1) else {
                eprintln!("run requires a command string\n{}", usage());
                std::process::exit(2);
            };
            let budget = flag_value(&argv, "--max-output-bytes")
                .and_then(|v| v.parse().ok())
                .unwrap_or(DEFAULT_RUN_MAX_OUTPUT_BYTES);
            let (text, code) = do_run(
                cmd,
                flag_value(&argv, "--cwd").as_deref(),
                flag_value(&argv, "--timeout-ms").and_then(|v| v.parse().ok()),
                budget,
                argv.iter().any(|a| a == "--compact"),
            );
            println!("{text}");
            std::process::exit(code);
        }
        "run_batch" => {
            // Commands are the positional args before the first --flag.
            let cmds: Vec<String> = argv[1..]
                .iter()
                .take_while(|a| !a.starts_with("--"))
                .cloned()
                .collect();
            if cmds.is_empty() {
                eprintln!("run_batch requires at least one command\n{}", usage());
                std::process::exit(2);
            }
            let budget = flag_value(&argv, "--max-output-bytes")
                .and_then(|v| v.parse().ok())
                .unwrap_or(DEFAULT_BATCH_MAX_OUTPUT_BYTES);
            let (text, any_fail) = do_batch(
                &cmds,
                flag_value(&argv, "--cwd").as_deref(),
                flag_value(&argv, "--timeout-ms").and_then(|v| v.parse().ok()),
                budget,
                argv.iter().any(|a| a == "--compact"),
            );
            println!("{text}");
            std::process::exit(if any_fail { 1 } else { 0 });
        }
        "get" => {
            let Some(id) = argv.get(1) else {
                eprintln!("get requires a spill id\n{}", usage());
                std::process::exit(2);
            };
            if id.contains('/') || id.contains('\\') {
                eprintln!(
                    "get takes a spill id only, not a path: '{id}'\n{}",
                    usage()
                );
                std::process::exit(2);
            }
            let text = match digest::load_spill(id) {
                Ok(t) => t,
                Err(e) => {
                    eprintln!("cannot load '{id}': {e}");
                    std::process::exit(1);
                }
            };
            if let Some(range) = flag_value(&argv, "--lines") {
                let mut it = range.split('-');
                let a: usize = it.next().and_then(|v| v.parse().ok()).unwrap_or(1);
                let b: usize = it.next().and_then(|v| v.parse().ok()).unwrap_or(a);
                println!("{}", digest::extract_lines(&text, a, b));
            } else if let Some(pat) = flag_value(&argv, "--find") {
                println!("{}", digest::extract_find(&text, &pat, 200));
            } else if let Some(name) = flag_value(&argv, "--section") {
                println!(
                    "{}",
                    digest::extract_section(&text, &name, DEFAULT_RUN_MAX_OUTPUT_BYTES)
                );
            } else {
                println!(
                    "{}",
                    digest::smart_digest(&text, digest::DEFAULT_DIGEST_BUDGET_BYTES)
                );
            }
        }
        other => {
            eprintln!("unknown subcommand '{other}'\n{}", usage());
            std::process::exit(2);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tool_schemas_have_exactly_three_tools_and_no_anyof_oneof() {
        let schemas = tool_schemas();
        let arr = schemas.as_array().unwrap();
        assert_eq!(arr.len(), 3);
        let names: Vec<&str> = arr.iter().map(|t| t["name"].as_str().unwrap()).collect();
        assert_eq!(names, vec!["run", "run_batch", "session"]);
        let text = serde_json::to_string(&schemas).unwrap();
        assert!(!text.contains("anyOf"), "schema must not contain anyOf");
        assert!(!text.contains("oneOf"), "schema must not contain oneOf");
    }

    #[test]
    fn mcp_invalid_args_are_jsonrpc_errors() {
        let m = SessionManager::new();
        assert_eq!(
            call_tool(&m, "run", &json!({"cmd": 42})).unwrap_err().0,
            -32602
        );
        assert_eq!(call_tool(&m, "nope", &json!({})).unwrap_err().0, -32602);
        assert_eq!(
            call_tool(&m, "run_batch", &json!({"cmds": ["echo a", 3]}))
                .unwrap_err()
                .0,
            -32602
        );
    }

    #[test]
    fn usage_describes_get_as_spill_id_only() {
        let u = usage();
        assert!(u.contains("get <id>"), "{u}");
        assert!(!u.contains("<id|path>"), "get must not advertise paths: {u}");
    }

    #[test]
    fn mcp_run_tool_echo() {
        let m = SessionManager::new();
        let (text, is_err) =
            call_tool(&m, "run", &json!({"cmd": "echo mcp-ok"})).expect("valid call");
        assert!(!is_err, "{text}");
        assert!(text.contains("mcp-ok"), "{text}");
    }
}
