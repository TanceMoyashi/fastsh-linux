use crate::digest;
use serde_json::Value;
use std::collections::{HashMap, VecDeque};
use std::fs::OpenOptions;
use std::io::{self, Write};
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc;

const MAX_CONCURRENCY: usize = 32;
const FALLBACK_CONCURRENCY: usize = 16;
const MAX_OUT_BYTES: usize = 16 * 1024;

pub(crate) struct BatchJob {
    pub id: Option<String>,
    pub cmd: String,
    pub cwd: Option<String>,
    pub timeout_ms: Option<u64>,
    after: Vec<String>,
    after_any: Vec<String>,
}

impl BatchJob {
    pub fn anonymous(cmd: String) -> Self {
        Self {
            id: None,
            cmd,
            cwd: None,
            timeout_ms: None,
            after: Vec::new(),
            after_any: Vec::new(),
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct BatchOptions {
    max_concurrency: usize,
    fail_fast: bool,
}

impl BatchOptions {
    pub(crate) fn new(max_concurrency: Option<i128>, fail_fast: bool) -> Self {
        let max_concurrency = match max_concurrency {
            Some(n) => n.clamp(1, MAX_CONCURRENCY as i128) as usize,
            None => std::thread::available_parallelism()
                .map(|n| n.get().min(MAX_CONCURRENCY))
                .unwrap_or(FALLBACK_CONCURRENCY),
        };
        Self {
            max_concurrency,
            fail_fast,
        }
    }
}

pub(crate) fn parse(args: &Value) -> Result<(Vec<BatchJob>, BatchOptions), String> {
    fn strings(value: &Value, field: &str) -> Result<Vec<String>, String> {
        let entries = value
            .as_array()
            .ok_or_else(|| format!("`{field}` must be an array of strings"))?;
        entries
            .iter()
            .map(|v| {
                v.as_str()
                    .map(str::to_owned)
                    .ok_or_else(|| format!("`{field}` must contain only strings"))
            })
            .collect()
    }

    let mut jobs = Vec::new();
    if let Some(cmds) = args.get("cmds").filter(|v| !v.is_null()) {
        jobs.extend(strings(cmds, "cmds")?.into_iter().map(BatchJob::anonymous));
    }
    if let Some(entries) = args.get("jobs").filter(|v| !v.is_null()) {
        let entries = entries.as_array().ok_or("`jobs` must be an array")?;
        for (idx, entry) in entries.iter().enumerate() {
            let entry = entry
                .as_object()
                .ok_or_else(|| format!("jobs[{idx}] must be an object"))?;
            let string = |field| {
                entry
                    .get(field)
                    .filter(|v| !v.is_null())
                    .map(|v| {
                        v.as_str()
                            .map(str::to_owned)
                            .ok_or_else(|| format!("jobs[{idx}].{field} must be a string"))
                    })
                    .transpose()
            };
            let dependencies = |field| {
                entry
                    .get(field)
                    .filter(|v| !v.is_null())
                    .map_or_else(|| Ok(Vec::new()), |v| strings(v, field))
            };
            jobs.push(BatchJob {
                id: string("id")?,
                cmd: string("cmd")?.ok_or_else(|| format!("jobs[{idx}] requires `cmd`"))?,
                cwd: string("cwd")?,
                timeout_ms: entry
                    .get("timeout_ms")
                    .filter(|v| !v.is_null())
                    .map(|v| {
                        v.as_u64().ok_or_else(|| {
                            format!("jobs[{idx}].timeout_ms must be a non-negative integer")
                        })
                    })
                    .transpose()?,
                after: dependencies("after")?,
                after_any: dependencies("after_any")?,
            });
        }
    }
    if jobs.is_empty() {
        return Err("provide at least one command in `cmds` or `jobs`".into());
    }
    let max_concurrency = match args.get("max_concurrency") {
        None | Some(Value::Null) => None,
        Some(value) => Some(
            value
                .as_i64()
                .map(i128::from)
                .or_else(|| value.as_u64().map(i128::from))
                .ok_or("`max_concurrency` must be an integer")?,
        ),
    };
    let fail_fast = match args.get("fail_fast") {
        None | Some(Value::Null) => false,
        Some(value) => value.as_bool().ok_or("`fail_fast` must be a boolean")?,
    };
    Ok((jobs, BatchOptions::new(max_concurrency, fail_fast)))
}

struct Graph {
    after: Vec<Vec<usize>>,
    after_any: Vec<Vec<usize>>,
    dependents: Vec<Vec<usize>>,
    pending: Vec<usize>,
}

impl Graph {
    fn new(jobs: &[BatchJob]) -> Result<Self, String> {
        let mut ids = HashMap::new();
        for (idx, job) in jobs.iter().enumerate() {
            if let Some(id) = job.id.as_deref() {
                if id.is_empty() || !id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
                    return Err(format!("invalid job id '{id}' (must match [A-Za-z0-9_]+)"));
                }
                if ids.insert(id, idx).is_some() {
                    return Err(format!("duplicate job id '{id}'"));
                }
            }
        }

        let resolve = |deps: &[String]| -> Result<Vec<usize>, String> {
            deps.iter()
                .map(|id| {
                    ids.get(id.as_str())
                        .copied()
                        .ok_or_else(|| format!("unknown dependency id '{id}'"))
                })
                .collect()
        };
        let mut graph = Self {
            after: Vec::new(),
            after_any: Vec::new(),
            dependents: vec![Vec::new(); jobs.len()],
            pending: Vec::new(),
        };
        for (idx, job) in jobs.iter().enumerate() {
            let after = resolve(&job.after)?;
            let after_any = resolve(&job.after_any)?;
            for &dep in after.iter().chain(&after_any) {
                graph.dependents[dep].push(idx);
            }
            graph.pending.push(after.len() + after_any.len());
            graph.after.push(after);
            graph.after_any.push(after_any);
        }

        let mut pending = graph.pending.clone();
        let mut ready = ready_jobs(&pending);
        let mut visited = 0;
        while let Some(idx) = ready.pop_front() {
            visited += 1;
            release(&mut pending, &mut ready, &graph.dependents[idx]);
        }
        if visited != jobs.len() {
            return Err("dependency cycle detected in run_batch `after` graph".into());
        }
        Ok(graph)
    }
}

fn ready_jobs(pending: &[usize]) -> VecDeque<usize> {
    pending
        .iter()
        .enumerate()
        .filter_map(|(idx, &count)| (count == 0).then_some(idx))
        .collect()
}

fn release(pending: &mut [usize], ready: &mut VecDeque<usize>, dependents: &[usize]) {
    for &idx in dependents {
        pending[idx] -= 1;
        if pending[idx] == 0 {
            ready.push_back(idx);
        }
    }
}

pub(crate) struct JobOutput {
    pub body: String,
    pub code: i32,
    pub footer: String,
    pub truncated: bool,
    pub stdout: Option<Vec<u8>>,
}

#[derive(Default)]
struct OutputFiles(Vec<PathBuf>);

impl OutputFiles {
    fn save(&mut self, stdout: &[u8]) -> io::Result<String> {
        static NEXT_FILE: AtomicU64 = AtomicU64::new(0);
        let dir = digest::cache_dir();
        digest::ensure_private_dir(&dir)?;
        let dir = dir.canonicalize()?;
        loop {
            let seq = NEXT_FILE.fetch_add(1, Ordering::Relaxed);
            let path = dir.join(format!("batch-{}-{seq}.stdout", std::process::id()));
            match OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&path)
            {
                Ok(mut file) => {
                    self.0.push(path.clone());
                    file.set_permissions(std::fs::Permissions::from_mode(0o600))?;
                    file.write_all(stdout)?;
                    return path.into_os_string().into_string().map_err(|_| {
                        io::Error::new(io::ErrorKind::InvalidData, "cache path is not UTF-8")
                    });
                }
                Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(e) => return Err(e),
            }
        }
    }
}

impl Drop for OutputFiles {
    fn drop(&mut self) {
        for path in &self.0 {
            let _ = std::fs::remove_file(path);
        }
    }
}

pub(crate) fn execute(
    jobs: &[BatchJob],
    cwd: Option<&str>,
    timeout_ms: Option<u64>,
    options: BatchOptions,
) -> Result<Vec<JobOutput>, String> {
    let mut graph = Graph::new(jobs)?;
    let mut ready = ready_jobs(&graph.pending);
    let mut results: Vec<Option<JobOutput>> = (0..jobs.len()).map(|_| None).collect();
    let mut exports = vec![Vec::new(); jobs.len()];
    let mut files = OutputFiles::default();
    let mut first_failure = None;

    std::thread::scope(|scope| {
        let (tx, rx) = mpsc::channel();
        let mut running = 0;
        while !ready.is_empty() || running > 0 {
            let mut completed = None;
            while first_failure.is_none() && running < options.max_concurrency {
                if options.fail_fast && running > 0 {
                    completed = rx.try_recv().ok();
                    if completed.is_some() {
                        break;
                    }
                }
                let Some(idx) = ready.pop_front() else { break };
                let job = &jobs[idx];
                if let Some(&dep) = graph.after[idx]
                    .iter()
                    .find(|&&dep| results[dep].as_ref().unwrap().code != 0)
                {
                    let id = jobs[dep].id.as_deref().unwrap();
                    results[idx] = Some(JobOutput {
                        body: format!("skipped: dependency '{id}' failed"),
                        code: 1,
                        footer: "[skipped]".into(),
                        truncated: false,
                        stdout: None,
                    });
                    release(&mut graph.pending, &mut ready, &graph.dependents[idx]);
                    continue;
                }

                let mut deps: Vec<_> = graph.after[idx]
                    .iter()
                    .chain(&graph.after_any[idx])
                    .copied()
                    .collect();
                deps.sort_unstable();
                deps.dedup();
                let env = deps
                    .into_iter()
                    .flat_map(|dep| exports[dep].iter().cloned())
                    .collect();
                let tx = tx.clone();
                std::thread::Builder::new()
                    .spawn_scoped(scope, move || {
                        let output = std::panic::catch_unwind(|| {
                            crate::run_raw(
                                &job.cmd,
                                job.cwd.as_deref().or(cwd),
                                job.timeout_ms.or(timeout_ms),
                                env,
                            )
                        })
                        .unwrap_or_else(|_| JobOutput {
                            body: "[thread panicked]".into(),
                            code: 1,
                            footer: String::new(),
                            truncated: false,
                            stdout: None,
                        });
                        let _ = tx.send((idx, output));
                    })
                    .map_err(|e| format!("could not start batch worker: {e}"))?;
                running += 1;
            }

            if running == 0 {
                break;
            }
            let (idx, mut output) = completed.unwrap_or_else(|| rx.recv().unwrap());
            if options.fail_fast && output.code != 0 {
                first_failure.get_or_insert(idx);
            }
            running -= 1;
            if let (Some(id), Some(stdout)) = (jobs[idx].id.as_deref(), output.stdout.take()) {
                let referenced = !graph.dependents[idx].is_empty();
                if referenced {
                    let decoded = String::from_utf8_lossy(&stdout);
                    let trimmed = decoded.trim_end();
                    // POSIX environment values cannot contain NUL bytes.
                    let end =
                        digest::floor_char_boundary(trimmed, MAX_OUT_BYTES.min(trimmed.len()));
                    let value = trimmed[..end].replace('\0', "�");
                    let end = digest::floor_char_boundary(&value, MAX_OUT_BYTES.min(value.len()));
                    exports[idx].push((format!("OUT_{id}"), value[..end].to_owned()));
                    if first_failure.is_none() {
                        if let Ok(path) = files.save(&stdout) {
                            exports[idx].push((format!("FILE_{id}"), path));
                        }
                    }
                }
            }
            results[idx] = Some(output);
            if first_failure.is_some() {
                ready.clear();
            } else {
                release(&mut graph.pending, &mut ready, &graph.dependents[idx]);
            }
        }
        Ok::<_, String>(())
    })?;

    if let Some(idx) = first_failure {
        let number = idx + 1;
        let label = match jobs[idx].id.as_deref() {
            Some(id) => format!("{number} (id {id})"),
            None => number.to_string(),
        };
        for result in results.iter_mut().filter(|result| result.is_none()) {
            *result = Some(JobOutput {
                body: format!("skipped: fail_fast — cancelled after job {label} failed"),
                code: 1,
                footer: "[skipped]".into(),
                truncated: false,
                stdout: None,
            });
        }
    }

    Ok(results.into_iter().map(Option::unwrap).collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{call_tool, session::SessionManager};
    use serde_json::json;
    use std::time::{Duration, Instant};

    fn batch(mut args: Value) -> (String, bool) {
        // The spill tests temporarily point XDG_CACHE_HOME at test fixtures.
        let _guard = digest::tests::CACHE_LOCK.lock().unwrap();
        args["max_output_bytes"] = json!(0);
        call_tool(
            &SessionManager::new(),
            "run_batch",
            &args,
            digest::DEFAULT_BATCH_MAX_OUTPUT_BYTES,
        )
        .unwrap()
    }

    #[test]
    fn chain_waits_for_success_and_keeps_input_order() {
        let (text, failed) = batch(json!({
            "cmds": ["echo plain"],
            "jobs": [
                {"id": "b", "cmd": "test -f \"$FILE_a\" && echo ordered", "after": ["a"]},
                {"id": "a", "cmd": "sleep 0.03; echo done"}
            ]
        }));
        assert!(!failed, "{text}");
        assert!(text.starts_with("=== job 1 ===\nplain\n"), "{text}");
        assert!(text.contains("=== job 2 (b) ===\nordered\n"), "{text}");
        assert!(text.contains("=== job 3 (a) ===\ndone\n"), "{text}");
    }

    #[test]
    fn failed_dependency_skips_job() {
        let (text, failed) = batch(json!({"jobs": [
            {"id": "a", "cmd": "exit 7"},
            {"id": "b", "cmd": "echo should-not-run", "after": ["a"]}
        ]}));
        assert!(failed);
        assert!(
            text.contains("=== job 2 (b) ===\nskipped: dependency 'a' failed\n[skipped]"),
            "{text}"
        );
        assert!(!text.contains("should-not-run"), "{text}");
    }

    #[test]
    fn after_any_runs_after_failure_and_receives_stdout() {
        let (text, failed) = batch(json!({"jobs": [
            {"id": "a", "cmd": "echo produced; exit 7"},
            {"id": "b", "cmd": "echo got:\"$OUT_a\"", "after_any": ["a"]}
        ]}));
        assert!(failed);
        assert!(text.contains("=== job 2 (b) ===\ngot:produced\n"), "{text}");
    }

    #[test]
    fn skip_propagates_through_after_but_releases_after_any() {
        let (text, failed) = batch(json!({"jobs": [
            {"id": "a", "cmd": "exit 1"},
            {"id": "b", "cmd": "false", "after": ["a"]},
            {"id": "c", "cmd": "false", "after": ["b"]},
            {"id": "d", "cmd": "echo continued", "after_any": ["b", "c"]}
        ]}));
        assert!(failed);
        assert!(
            text.contains("skipped: dependency 'a' failed\n[skipped]"),
            "{text}"
        );
        assert!(
            text.contains("skipped: dependency 'b' failed\n[skipped]"),
            "{text}"
        );
        assert!(text.contains("=== job 4 (d) ===\ncontinued\n"), "{text}");
    }

    #[test]
    fn cycle_is_rejected_before_execution() {
        let (text, failed) = batch(json!({"jobs": [
            {"id": "a", "cmd": "true", "after": ["b"]},
            {"id": "b", "cmd": "true", "after_any": ["a"]}
        ]}));
        assert!(failed);
        assert_eq!(
            text,
            "[error] dependency cycle detected in run_batch `after` graph"
        );
    }

    #[test]
    fn self_dependency_is_rejected_as_a_cycle() {
        let (text, failed) = batch(json!({"jobs": [
            {"id": "a", "cmd": "true", "after": ["a"]}
        ]}));
        assert!(failed);
        assert_eq!(
            text,
            "[error] dependency cycle detected in run_batch `after` graph"
        );
    }

    #[test]
    fn bad_ids_are_execution_errors() {
        for (jobs, expected) in [
            (
                json!([{"cmd": "true", "after": ["missing"]}]),
                "unknown dependency id 'missing'",
            ),
            (
                json!([{"id": "x", "cmd": "true"}, {"id": "x", "cmd": "true"}]),
                "duplicate job id 'x'",
            ),
            (
                json!([{"id": "bad-id", "cmd": "true"}]),
                "invalid job id 'bad-id' (must match [A-Za-z0-9_]+)",
            ),
        ] {
            assert_eq!(
                batch(json!({"jobs": jobs})),
                (format!("[error] {expected}"), true)
            );
        }
    }

    #[test]
    fn malformed_jobs_are_argument_errors() {
        for job in [
            json!(null),
            json!({"id": "x"}),
            json!({"cmd": false}),
            json!({"cmd": "true", "after": ["x", 7]}),
            json!({"cmd": "true", "timeout_ms": "slow"}),
        ] {
            assert_eq!(
                call_tool(
                    &SessionManager::new(),
                    "run_batch",
                    &json!({"jobs": [job]}),
                    digest::DEFAULT_BATCH_MAX_OUTPUT_BYTES
                )
                .unwrap_err()
                .0,
                -32602
            );
        }
    }

    #[test]
    fn out_contains_only_trimmed_stdout() {
        let (text, failed) = batch(json!({"jobs": [
            {"id": "a", "cmd": "printf 'hello  \\n'; echo secret >&2"},
            {"cmd": "printf '<%s>\\n' \"$OUT_a\"", "after": ["a"]}
        ]}));
        assert!(!failed, "{text}");
        assert!(text.contains("=== job 2 ===\n<hello>\n"), "{text}");
    }

    #[test]
    fn out_is_capped_at_16384_bytes() {
        let (text, failed) = batch(json!({"jobs": [
            {"id": "a", "cmd": "head -c 20000 /dev/zero | tr '\\0' x"},
            {"cmd": "printf %s \"$OUT_a\" | wc -c", "after": ["a"]}
        ]}));
        assert!(!failed, "{text}");
        let length: usize = text
            .split_once("=== job 2 ===\n")
            .unwrap()
            .1
            .lines()
            .next()
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert!((1..=16384).contains(&length), "OUT_a has {length} bytes");
    }

    #[test]
    fn file_contains_full_stdout_and_is_removed_after_batch() {
        let (text, failed) = batch(json!({"jobs": [
            {"id": "a", "cmd": "head -c 5000 /dev/zero | tr '\\0' x; printf '\\377\\n'"},
            {"cmd": "printf 'file=%s\\n' \"$FILE_a\"; stat -c '%a' \"$FILE_a\"; wc -c < \"$FILE_a\"; tail -c 2 \"$FILE_a\" | od -An -tu1 | awk '{ print $1 }'", "after": ["a"]}
        ]}));
        assert!(!failed, "{text}");
        assert!(text.contains("\n600\n5002\n255\n"), "{text}");
        let path = text
            .lines()
            .find_map(|line| line.strip_prefix("file="))
            .unwrap();
        assert!(!std::path::Path::new(path).exists(), "{path}");
    }

    #[test]
    fn options_clamp_concurrency_and_validate_types() {
        for (value, expected) in [
            (json!(-1), 1),
            (json!(0), 1),
            (json!(100), 32),
            (json!(u64::MAX), 32),
        ] {
            let (_, options) = parse(&json!({"cmds": [":"], "max_concurrency": value})).unwrap();
            assert_eq!(options.max_concurrency, expected);
            assert!(!options.fail_fast);
        }
        let (_, options) = parse(&json!({"cmds": [":"], "fail_fast": true})).unwrap();
        assert!((1..=32).contains(&options.max_concurrency));
        assert!(options.fail_fast);

        for args in [
            json!({"cmds": [":"], "max_concurrency": 1.5}),
            json!({"cmds": [":"], "max_concurrency": "2"}),
            json!({"cmds": [":"], "fail_fast": 1}),
        ] {
            let error = call_tool(&SessionManager::new(), "run_batch", &args, 8_800).unwrap_err();
            assert_eq!(error.0, -32602);
        }
    }

    #[test]
    fn concurrency_limit_controls_parallel_execution() {
        let mut args =
            json!({"cmds": ["sleep 0.3", "sleep 0.3", "sleep 0.3"], "max_concurrency": 1});
        let (jobs, options) = parse(&args).unwrap();
        let start = Instant::now();
        assert!(execute(&jobs, None, None, options)
            .unwrap()
            .iter()
            .all(|out| out.code == 0));
        let serial = start.elapsed();
        assert!(serial >= Duration::from_millis(850), "{serial:?}");

        args["max_concurrency"] = json!(3);
        let (jobs, options) = parse(&args).unwrap();
        let start = Instant::now();
        assert!(execute(&jobs, None, None, options)
            .unwrap()
            .iter()
            .all(|out| out.code == 0));
        let parallel = start.elapsed();
        assert!(parallel < serial, "{parallel:?} vs {serial:?}");
    }

    #[test]
    fn fail_fast_cancels_serial_queue() {
        let mut args = json!({
            "cmds": ["exit 7", "sleep 0.5; echo second ran", "sleep 0.5; echo third ran"],
            "max_concurrency": 1,
            "fail_fast": true
        });
        let (jobs, options) = parse(&args).unwrap();
        let start = Instant::now();
        let cancelled = execute(&jobs, None, None, options).unwrap();
        let cancelled_elapsed = start.elapsed();
        assert_eq!(cancelled[0].code, 7);
        for output in &cancelled[1..] {
            assert_eq!(output.code, 1);
            assert_eq!(output.footer, "[skipped]");
            assert!(output
                .body
                .contains("fail_fast — cancelled after job 1 failed"));
        }

        args["fail_fast"] = json!(false);
        let (jobs, options) = parse(&args).unwrap();
        let start = Instant::now();
        let completed = execute(&jobs, None, None, options).unwrap();
        assert!(cancelled_elapsed < start.elapsed());
        assert_eq!(completed[0].code, 7);
        assert_eq!(completed[1].body.trim(), "second ran");
        assert_eq!(completed[2].body.trim(), "third ran");
        assert!(completed[1..].iter().all(|out| out.code == 0));
    }

    #[test]
    fn fail_fast_leaves_running_jobs_and_cancels_after_any_dependents() {
        let (text, failed) = batch(json!({
            "jobs": [
                {"id": "bad", "cmd": "sleep 0.1; exit 7"},
                {"cmd": "sleep 0.4; echo running job finished"},
                {"cmd": "echo queued job ran"},
                {"cmd": "echo dependent job ran", "after_any": ["bad"]}
            ],
            "max_concurrency": 2,
            "fail_fast": true
        }));
        assert!(failed, "{text}");
        assert!(text.contains("running job finished"), "{text}");
        assert!(!text.contains("queued job ran"), "{text}");
        assert!(!text.contains("dependent job ran"), "{text}");
        assert_eq!(
            text.matches("fail_fast — cancelled after job 1 (id bad) failed")
                .count(),
            2
        );
        assert_eq!(text.matches("[skipped]").count(), 2);
    }

    #[test]
    fn fail_fast_cancels_queued_jobs_after_timeout() {
        let (text, failed) = batch(json!({
            "cmds": [":"],
            "jobs": [
                {"id": "1", "cmd": "sleep 2", "timeout_ms": 50},
                {"cmd": "echo queued job ran"},
                {"cmd": "echo dependent job ran", "after_any": ["1"]}
            ],
            "max_concurrency": 1,
            "fail_fast": true
        }));
        assert!(failed, "{text}");
        assert!(text.contains("[timed out — process group killed]"), "{text}");
        assert!(!text.contains("queued job ran"), "{text}");
        assert!(!text.contains("dependent job ran"), "{text}");
        assert_eq!(
            text.matches("fail_fast — cancelled after job 2 (id 1) failed")
                .count(),
            2,
            "{text}"
        );
        assert_eq!(text.matches("[skipped]").count(), 2, "{text}");
    }

    #[test]
    fn plain_commands_run_in_parallel_in_input_order_with_explicit_limit() {
        assert_plain_commands_in_input_order(
            json!({
                "cmds": ["sleep 1; echo first", "sleep 0.7; echo second"],
                "max_concurrency": 2
            }),
            true,
        );
    }

    #[test]
    fn plain_commands_run_in_parallel_in_input_order() {
        let single_cpu = std::thread::available_parallelism().is_ok_and(|n| n.get() == 1);
        assert_plain_commands_in_input_order(
            json!({"cmds": ["sleep 1; echo first", "sleep 0.7; echo second"]}),
            !single_cpu,
        );
    }

    fn assert_plain_commands_in_input_order(args: Value, expect_parallel: bool) {
        // Do not include time waiting for other tests' cache fixtures.
        let _guard = digest::tests::CACHE_LOCK.lock().unwrap();
        let start = Instant::now();
        let (text, failed) = call_tool(
            &SessionManager::new(),
            "run_batch",
            &args,
            digest::DEFAULT_BATCH_MAX_OUTPUT_BYTES,
        )
        .unwrap();
        if expect_parallel {
            assert!(start.elapsed() < Duration::from_millis(1500));
        }
        assert!(!failed, "{text}");
        assert!(text.starts_with("=== job 1 ===\nfirst\n"), "{text}");
        assert!(text.contains("=== job 2 ===\nsecond\n"), "{text}");
    }
}
