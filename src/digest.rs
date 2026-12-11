// Portions derived from fastsh (https://github.com/QwinkleTee/fastsh),
// Copyright (c) 2026 fastsh contributors, MIT License.
// See LICENSE-MIT-upstream and PORTING.md for the per-file provenance ledger.
// Adapted from upstream src/output.rs and src/digest.rs at commit
// 57e79e390f929c9c7e908726b9a6d6493b14c919: strip_ansi, floor/ceil char
// boundary helpers, truncate_head_tail_strict, fold_compact, the fence
// tracker / fence-safe truncation, and the section-map ("L...") rendering
// approach are code ports. The document classifier and map builder are a
// reduced re-implementation of upstream smart_digest (upstream additionally
// handles BM25 query extraction, JSON skeletons, tables and build logs in
// depth; here headings, log-level runs and repeated-line runs are the
// section signals, which covers command output and logs on Linux).
//
// 0.1.3 follow-up to upstream v1.4.0 (commit
// 109cd1fe2f0fdee8998b4e9c1cd88846546b2f88): the signal classifier
// (SignalLevel / classify_signal_line
// with word-boundary matching, zero-count suppression and CJK keywords)
// is a code port of upstream output.rs at that commit, and the
// diagnostics surfacing in smart_digest adapts upstream commit 46dae40
// ("prioritize error blocks with context over warnings in log
// compaction") to this reduced map-based digest.

use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

pub const DEFAULT_RUN_MAX_OUTPUT_BYTES: usize = 16_384;
pub const DEFAULT_BATCH_MAX_OUTPUT_BYTES: usize = 8_800;
pub fn host_default_run_mtu(client_name: Option<&str>) -> usize {
    let name = client_name.unwrap_or_default().to_lowercase();
    if ["claude-code", "claude-desktop", "codex", "cursor"]
        .iter()
        .any(|host| name.contains(host))
    {
        DEFAULT_RUN_MAX_OUTPUT_BYTES
    } else {
        DEFAULT_BATCH_MAX_OUTPUT_BYTES
    }
}

pub const DEFAULT_DIGEST_BUDGET_BYTES: usize = DEFAULT_BATCH_MAX_OUTPUT_BYTES;

static SPILL_SEQ: AtomicU64 = AtomicU64::new(1);

// ---------------------------------------------------------------------------
// Cache / spill location (Linux adaptation: XDG cache dir instead of %TEMP%)
// ---------------------------------------------------------------------------

pub fn cache_dir() -> PathBuf {
    if let Ok(x) = std::env::var("XDG_CACHE_HOME") {
        if !x.trim().is_empty() {
            return PathBuf::from(x).join("fastsh-linux");
        }
    }
    if let Ok(h) = std::env::var("HOME") {
        if !h.trim().is_empty() {
            return PathBuf::from(h).join(".cache").join("fastsh-linux");
        }
    }
    std::env::temp_dir().join("fastsh-linux")
}

pub fn spill_dir() -> PathBuf {
    cache_dir().join("outputs")
}

/// Spill files older than this are deleted on the next `save_spill`
/// (audit 2026-12-08, Medium: spills had no automatic expiry).
pub const SPILL_TTL_SECS: u64 = 24 * 60 * 60;

/// Refuse to use `path` if it is a symlink. Applied to the cache and spill
/// directories so a planted symlink cannot redirect spill writes/reads to
/// another location (audit 2026-12-08, Medium: symlink redirection).
fn reject_symlink(path: &std::path::Path) -> std::io::Result<()> {
    match std::fs::symlink_metadata(path) {
        Ok(md) if md.file_type().is_symlink() => Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!(
                "refusing to use symlinked directory: {}",
                path.display()
            ),
        )),
        Ok(_) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(e),
    }
}

/// Ensure `path` exists as a directory with mode 0700. New directories
/// are created with 0700 from the start (DirBuilderExt::mode, so there is
/// no window with default permissions); pre-existing directories are
/// tightened to 0700 and a failure to do so is propagated — a directory we
/// cannot make owner-only must not silently receive spills
/// (fact-check 0.1.2 round 1).
pub(crate) fn ensure_private_dir(path: &std::path::Path) -> std::io::Result<()> {
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
    reject_symlink(path)?;
    match std::fs::symlink_metadata(path) {
        Ok(md) => {
            if !md.is_dir() {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidInput,
                    format!("cache path is not a directory: {}", path.display()),
                ));
            }
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))?;
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            // DirBuilder::create_dir_all is private; recursive create is
            // the public equivalent and applies the mode to every
            // directory it creates (fact-check 0.1.2 round 2).
            std::fs::DirBuilder::new()
                .mode(0o700)
                .recursive(true)
                .create(path)?;
        }
        Err(e) => return Err(e),
    }
    // Re-check after creation/tightening in case a component changed.
    reject_symlink(path)
}

/// Create the spill directory (and its cache parent) with owner-only
/// permissions, refusing symlinked components. Returns the spill dir.
fn ensure_spill_dir() -> std::io::Result<PathBuf> {
    let cache = cache_dir();
    let dir = spill_dir();
    ensure_private_dir(&cache)?;
    ensure_private_dir(&dir)?;
    Ok(dir)
}

/// True when `name` matches the exact spill filename shape this tool
/// generates: `out-<millis>-<pid>-<seq>-<16 hex>.txt`. Pruning must only
/// ever touch files in this reserved namespace (fact-check 0.1.2 round 1).
fn is_spill_filename(name: &str) -> bool {
    let Some(rest) = name
        .strip_prefix("out-")
        .and_then(|n| n.strip_suffix(".txt"))
    else {
        return false;
    };
    let parts: Vec<&str> = rest.split('-').collect();
    if parts.len() != 4 {
        return false;
    }
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    digits(parts[0])
        && digits(parts[1])
        && digits(parts[2])
        && parts[3].len() == 16
        && parts[3].bytes().all(|b| b.is_ascii_hexdigit())
}

/// Delete spill files (exact generated names only, regular files only)
/// older than SPILL_TTL_SECS. Other files in the directory — including
/// look-alike names and symlinks — are never touched. Best effort.
fn prune_expired_spills(dir: &std::path::Path) {
    let now = SystemTime::now();
    let ttl = std::time::Duration::from_secs(SPILL_TTL_SECS);
    let Ok(rd) = std::fs::read_dir(dir) else {
        return;
    };
    for entry in rd.flatten() {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if !is_spill_filename(&name) {
            continue;
        }
        // DirEntry::metadata does not follow symlinks; requiring a regular
        // file means a planted symlink is neither judged nor unlinked here.
        if let Ok(md) = entry.metadata() {
            if !md.is_file() {
                continue;
            }
            if let Ok(modified) = md.modified() {
                let expired = now
                    .duration_since(modified)
                    .map(|d| d > ttl)
                    .unwrap_or(false);
                if expired {
                    let _ = std::fs::remove_file(entry.path());
                }
            }
        }
    }
}

/// Save full text as a spill file and return its id (file stem) and path.
/// The id combines time, pid, a process-local sequence and random bytes,
/// and the file is created with O_EXCL so concurrent processes sharing one
/// cache directory can never overwrite each other's spills
/// (fact-check round 1, finding 4).
pub fn save_spill(text: &str) -> std::io::Result<(String, PathBuf)> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let dir = ensure_spill_dir()?;
    prune_expired_spills(&dir);
    let mut rand = [0u8; 8];
    {
        use std::io::Read;
        let _ = std::fs::File::open("/dev/urandom")
            .and_then(|mut f| f.read_exact(&mut rand))
            .map_err(|_| {
                // Fall back to time/pid-derived bytes if urandom is missing.
                let t = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_nanos();
                rand = (t as u64 ^ ((std::process::id() as u64) << 32)).to_le_bytes();
            });
    }
    let rand_hex: String = rand.iter().map(|b| format!("{b:02x}")).collect();
    for _ in 0..16 {
        let ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis();
        let seq = SPILL_SEQ.fetch_add(1, Ordering::Relaxed);
        let id = format!("out-{ms}-{}-{seq}-{rand_hex}", std::process::id());
        let path = dir.join(format!("{id}.txt"));
        match std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            // Owner-only: spills hold full command transcripts, which may
            // contain sensitive output (audit 2026-12-08, Medium).
            .mode(0o600)
            .open(&path)
        {
            Ok(mut f) => {
                if let Err(e) = f.write_all(text.as_bytes()) {
                    let _ = std::fs::remove_file(&path);
                    return Err(e);
                }
                return Ok((id, path));
            }
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(e),
        }
    }
    Err(std::io::Error::new(
        std::io::ErrorKind::AlreadyExists,
        "could not allocate a unique spill id",
    ))
}

/// Load a spill file by its id only. Ids are the file stems returned by
/// `save_spill`; anything containing a path separator (or otherwise not a
/// plain id) is rejected, so `get` cannot be used as a general file reader
/// (audit 2026-12-08, Low).
pub fn load_spill(id: &str) -> std::io::Result<String> {
    if id.is_empty()
        || id.contains('/')
        || id.contains('\\')
        || id.contains('\0')
        || id == "."
        || id == ".."
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            format!("invalid spill id '{id}': ids do not contain path separators"),
        ));
    }
    let dir = spill_dir();
    // Check the cache parent too: symlink_metadata on `dir` alone still
    // resolves a symlinked parent component (fact-check 0.1.2 round 1).
    reject_symlink(&cache_dir())?;
    reject_symlink(&dir)?;
    let path = dir.join(format!("{id}.txt"));
    // A planted symlink at the spill location must not redirect the read.
    match std::fs::symlink_metadata(&path) {
        Ok(md) if md.file_type().is_symlink() => {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("refusing to read symlinked spill file: {}", path.display()),
            ));
        }
        _ => {}
    }
    std::fs::read_to_string(path)
}

// ---------------------------------------------------------------------------
// ANSI stripping (code port of upstream output::strip_ansi)
// ---------------------------------------------------------------------------

/// Strips ANSI/VT CSI and OSC escape sequences while preserving plain UTF-8 text.
pub fn strip_ansi(input: &str) -> String {
    if !input.as_bytes().contains(&0x1b) {
        return input.to_string();
    }
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == 0x1b {
            if i + 1 >= bytes.len() {
                break;
            }
            match bytes[i + 1] {
                b'[' => {
                    let mut j = i + 2;
                    while j < bytes.len() && (0x20..=0x3f).contains(&bytes[j]) {
                        j += 1;
                    }
                    if j < bytes.len() && (0x40..=0x7e).contains(&bytes[j]) {
                        i = j + 1;
                    } else {
                        i = j;
                    }
                }
                b']' => {
                    let mut j = i + 2;
                    let mut closed = false;
                    while j < bytes.len() {
                        if bytes[j] == 0x07 {
                            j += 1;
                            closed = true;
                            break;
                        }
                        if bytes[j] == 0x1b && j + 1 < bytes.len() && bytes[j + 1] == b'\\' {
                            j += 2;
                            closed = true;
                            break;
                        }
                        if bytes[j] == b'\n' {
                            break;
                        }
                        j += 1;
                    }
                    i = if closed { j } else { i + 2 };
                }
                _ => {
                    let b1 = bytes[i + 1];
                    if (0x20..=0x2f).contains(&b1) {
                        let mut j = i + 2;
                        while j < bytes.len() && (0x20..=0x2f).contains(&bytes[j]) {
                            j += 1;
                        }
                        if j < bytes.len() && (0x30..=0x7e).contains(&bytes[j]) {
                            j += 1;
                        }
                        i = j;
                    } else if (0x30..=0x7e).contains(&b1) {
                        i += 2;
                    } else {
                        i += 1;
                    }
                }
            }
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out).unwrap_or_else(|e| String::from_utf8_lossy(e.as_bytes()).into_owned())
}

// ---------------------------------------------------------------------------
// UTF-8 boundary helpers (code port of upstream output.rs)
// ---------------------------------------------------------------------------

pub fn floor_char_boundary(s: &str, mut idx: usize) -> usize {
    idx = idx.min(s.len());
    while idx > 0 && !s.is_char_boundary(idx) {
        idx -= 1;
    }
    idx
}

pub fn ceil_char_boundary(s: &str, mut idx: usize) -> usize {
    idx = idx.min(s.len());
    while idx < s.len() && !s.is_char_boundary(idx) {
        idx += 1;
    }
    idx
}

/// Strictly truncates UTF-8 `text` keeping head and tail so the result is
/// NEVER longer than `max_bytes` (when `max_bytes > 0`).
/// (Code port of upstream output::truncate_head_tail_strict.)
pub fn truncate_head_tail_strict(text: &str, max_bytes: usize, note: &str) -> String {
    if max_bytes == 0 || text.len() <= max_bytes {
        return text.to_string();
    }
    let total = text.len();
    let probe_marker = format!(
        "\n\n... [output capped: {total} bytes total, {total} bytes omitted; {note}] ...\n\n"
    );
    if max_bytes > probe_marker.len() + 32 {
        let body_budget = max_bytes - probe_marker.len();
        let head_target = body_budget / 2;
        let tail_target = body_budget - head_target;
        let mut head_end = floor_char_boundary(text, head_target);
        if let Some(nl) = text[..head_end].rfind('\n') {
            if nl > head_end / 3 {
                head_end = nl + 1;
            }
        }
        let raw_tail_start = total.saturating_sub(tail_target);
        let mut tail_start = ceil_char_boundary(text, raw_tail_start.max(head_end));
        if let Some(nl) = text[tail_start..].find('\n') {
            if tail_start + nl + 1 < total {
                tail_start += nl + 1;
            }
        }
        let head = text[..head_end].trim_end_matches('\n');
        let tail = text[tail_start..].trim_start_matches('\n');
        let omitted = total.saturating_sub(head.len() + tail.len());
        let candidate = if tail.is_empty() {
            format!("{head}\n\n... [output capped: {total} bytes total, {omitted} bytes omitted; {note}] ...")
        } else {
            format!("{head}\n\n... [output capped: {total} bytes total, {omitted} bytes omitted; {note}] ...\n\n{tail}")
        };
        if candidate.len() <= max_bytes {
            return candidate;
        }
    }
    let compact_marker = if note.is_empty() {
        format!("\n... [capped: {total}B] ...\n")
    } else {
        format!("\n... [capped: {total}B; {note}] ...\n")
    };
    if max_bytes > compact_marker.len() + 8 {
        let keep = max_bytes - compact_marker.len();
        let head_end = floor_char_boundary(text, keep);
        let candidate = format!("{}{}", &text[..head_end], compact_marker);
        if candidate.len() <= max_bytes {
            return candidate;
        }
    }
    let short = format!("[capped: {total}B; {note}]");
    if short.len() <= max_bytes {
        return short;
    }
    let minimal = format!("[capped: {total}B]");
    if minimal.len() <= max_bytes {
        return minimal;
    }
    text[..floor_char_boundary(text, max_bytes)].to_string()
}

// ---------------------------------------------------------------------------
// fold_compact (code port of upstream output::fold_compact)
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Signal classification (code port of upstream output.rs at v1.4.0,
// commit 109cd1fe2f0fdee8998b4e9c1cd88846546b2f88: SignalLevel,
// classify_signal_line and its helpers replace the naive substring-based
// is_critical_signal_line used up to 0.1.2). Improvements over the old
// substring matching: keywords must sit on identifier word boundaries
// ("terror" is not an error), zero counts are not failures ("0 failed",
// "Errors: 0", "exit code 0"), build/test chatter shapes win over
// keywords inside names ("Compiling error_handling" is chatter), and
// errors are distinguished from warnings so digests can prioritize them.
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum SignalLevel {
    None,
    Warning,
    Error,
}

fn is_ident_word_boundary(raw_bytes: &[u8], lower_bytes: &[u8], pos: usize, end: usize) -> bool {
    let left_ok = pos == 0
        || (!lower_bytes[pos - 1].is_ascii_alphanumeric() && lower_bytes[pos - 1] != b'_')
        || (raw_bytes[pos].is_ascii_uppercase() && raw_bytes[pos - 1].is_ascii_lowercase());
    let right_ok = end >= lower_bytes.len()
        || (!lower_bytes[end].is_ascii_alphanumeric() && lower_bytes[end] != b'_');
    left_ok && right_ok
}

fn has_signal_word(trimmed: &str, lower: &str, kw: &str, suffixes: &[&str]) -> bool {
    let raw_bytes = trimmed.as_bytes();
    let lower_bytes = lower.as_bytes();
    if raw_bytes.len() != lower_bytes.len() {
        return lower.contains(kw);
    }
    let mut start = 0usize;
    while let Some(rel) = lower[start..].find(kw) {
        let pos = start + rel;
        let base_end = pos + kw.len();
        for suf in suffixes {
            if lower[base_end..].starts_with(suf) {
                let end = base_end + suf.len();
                if is_ident_word_boundary(raw_bytes, lower_bytes, pos, end) {
                    return true;
                }
            }
        }
        start = pos + 1;
    }
    false
}

fn contains_keyword_outside_zero_count(
    trimmed: &str,
    lower: &str,
    kw: &str,
    allow_plural_s: bool,
) -> bool {
    let raw_bytes = trimmed.as_bytes();
    let bytes = lower.as_bytes();
    let same_len = raw_bytes.len() == bytes.len();
    let mut start = 0usize;
    while let Some(rel) = lower[start..].find(kw) {
        let pos = start + rel;
        let mut after = pos + kw.len();
        if allow_plural_s && bytes.get(after) == Some(&b's') {
            after += 1;
        }
        if same_len && !is_ident_word_boundary(raw_bytes, bytes, pos, after) {
            start = pos + 1;
            continue;
        }

        // Ignore `<standalone '0'> <kw>` (e.g. "0 failed", "0 errors") while keeping "10 failed".
        let mut preceded_by_zero = false;
        let mut p = pos;
        while p > 0 && (bytes[p - 1] == b' ' || bytes[p - 1] == b'\t') {
            p -= 1;
        }
        if p > 0 && bytes[p - 1] == b'0' {
            let before_zero_is_boundary = p < 2 || !bytes[p - 2].is_ascii_alphanumeric();
            if before_zero_is_boundary {
                preceded_by_zero = true;
            }
        }

        // Ignore `<kw>[s][:|=] <standalone '0'>` (e.g. "Errors: 0", "failed: 0").
        let mut followed_by_zero = false;
        let mut q = pos + kw.len();
        if q < bytes.len() && bytes[q] == b's' {
            q += 1;
        }
        if q < bytes.len() && (bytes[q] == b':' || bytes[q] == b'=') {
            q += 1;
            while q < bytes.len() && (bytes[q] == b' ' || bytes[q] == b'\t') {
                q += 1;
            }
            if q < bytes.len() && bytes[q] == b'0' {
                let after_zero_is_boundary =
                    q + 1 >= bytes.len() || !bytes[q + 1].is_ascii_alphanumeric();
                if after_zero_is_boundary {
                    followed_by_zero = true;
                }
            }
        }

        if !preceded_by_zero && !followed_by_zero {
            return true;
        }
        start = pos + 1;
    }
    false
}

fn contains_cjk_error_outside_zero(trimmed: &str, kw: &str) -> bool {
    let mut start = 0usize;
    while let Some(rel) = trimmed[start..].find(kw) {
        let pos = start + rel;
        let before = trimmed[..pos].trim_end();
        let zero_prefixed = before
            .strip_suffix('0')
            .is_some_and(|rest| rest.chars().next_back().is_none_or(|c| !c.is_ascii_alphanumeric()))
            || before.strip_suffix("0个").is_some_and(|rest| {
                rest.chars().next_back().is_none_or(|c| !c.is_ascii_alphanumeric())
            })
            || before.ends_with('无')
            || before.ends_with("没有");
        if !zero_prefixed {
            return true;
        }
        start = pos + kw.len();
    }
    false
}

fn is_build_chatter_shape(trimmed: &str, lower: &str) -> bool {
    let prefix_match = trimmed.starts_with("Compiling ")
        || trimmed.starts_with("Downloading ")
        || trimmed.starts_with("Downloaded ")
        || trimmed.starts_with("Updating ")
        || trimmed.starts_with("Blocking waiting for file lock")
        || trimmed.starts_with("Locking ")
        || trimmed.starts_with("Fresh ")
        || trimmed.starts_with("Checking ");
    prefix_match
        && !lower.contains("error:")
        && !lower.contains("error[")
        && !contains_keyword_outside_zero_count(trimmed, lower, "failed", false)
        && !has_signal_word(trimmed, lower, "fatal", &[""])
        && !has_signal_word(trimmed, lower, "panic", &["", "s", "ked", "king"])
        && !lower.contains("warning:")
}

fn is_passing_test_shape(trimmed: &str, lower: &str) -> bool {
    let pass_shape = (trimmed.starts_with("test ") && trimmed.ends_with("... ok"))
        || trimmed.starts_with("PASS ")
        || trimmed.starts_with("PASSED ")
        || trimmed.ends_with(" PASSED")
        || (trimmed.contains(" PASSED [") && trimmed.ends_with("%]"))
        || trimmed.starts_with("--- PASS")
        || (trimmed.starts_with("ok  ") && trimmed.contains('\t'))
        || trimmed.starts_with("✓ ");
    pass_shape
        && !contains_keyword_outside_zero_count(trimmed, lower, "failed", false)
        && !has_signal_word(trimmed, lower, "panic", &["", "s", "ked", "king"])
        && !lower.contains("error:")
        && !has_signal_word(trimmed, lower, "traceback", &[""])
        && !has_signal_word(trimmed, lower, "assertion", &["", "s"])
}

pub(crate) fn classify_signal_line_lower(trimmed: &str, lower: &str) -> SignalLevel {
    if is_build_chatter_shape(trimmed, lower) || is_passing_test_shape(trimmed, lower) {
        return SignalLevel::None;
    }

    let starts_hard = lower.starts_with("error")
        || lower.starts_with("fatal")
        || lower.starts_with("panic")
        || lower.starts_with("fail")
        || trimmed.starts_with("--- FAIL:")
        || trimmed.starts_with("--- FAIL ")
        || trimmed.starts_with("● ")
        || trimmed.starts_with("× ")
        || trimmed.starts_with("✕ ");
    let explicit_warning_prefix = !starts_hard
        && !lower.contains("fatal error")
        && !lower.contains(": error:")
        && !lower.contains("error[")
        && (lower.starts_with("warning:")
            || lower.starts_with("warning[")
            || lower.starts_with("warn:")
            || lower.starts_with("warn ")
            || lower.starts_with("[warn")
            || lower.contains(": warning:")
            || lower.contains(": warning ")
            || lower.contains("] warn")
            || trimmed.starts_with("警告")
            || trimmed.starts_with("[警告"));
    if explicit_warning_prefix {
        return SignalLevel::Warning;
    }

    let has_exit_err = (lower.contains(" exit ")
        || lower.contains("exit code")
        || lower.contains("exit status"))
        && !lower.contains("exit code 0")
        && !lower.contains("exit code: 0")
        && !lower.contains("exit status 0")
        && !lower.contains("exit status: 0");

    let is_hard = contains_keyword_outside_zero_count(trimmed, lower, "error", true)
        || contains_keyword_outside_zero_count(trimmed, lower, "failed", false)
        || contains_keyword_outside_zero_count(trimmed, lower, "failure", true)
        || has_signal_word(trimmed, lower, "panic", &["", "s", "ked", "king"])
        || has_signal_word(trimmed, lower, "traceback", &[""])
        || has_signal_word(trimmed, lower, "assertion", &["", "s"])
        || has_signal_word(trimmed, lower, "exception", &["", "s"])
        || has_signal_word(trimmed, lower, "fatal", &[""])
        || lower.contains("caused by:")
        || has_signal_word(trimmed, lower, "segfault", &["", "ed"])
        || lower.contains("segmentation fault")
        || lower.contains("core dumped")
        || lower.contains("stack overflow")
        || lower.contains("out of memory")
        || has_signal_word(trimmed, lower, "unhandled", &[""])
        || has_signal_word(trimmed, lower, "aborted", &[""])
        || lower.contains("abort trap")
        || lower.contains("undefined reference")
        || lower.contains("unresolved external")
        || lower.contains("cannot find")
        || lower.contains("no such file")
        || lower.contains("permission denied")
        || lower.contains("command not found")
        || lower == "fail"
        || lower.starts_with("fail ")
        || lower.starts_with("fail:")
        || lower.starts_with("fail\t")
        || trimmed.starts_with("--- FAIL:")
        || trimmed.starts_with("--- FAIL ")
        || trimmed.starts_with("● ")
        || trimmed.starts_with("× ")
        || trimmed.starts_with("✕ ")
        || lower.starts_with("err:")
        || lower.starts_with("err ")
        || lower.starts_with("[err]")
        || trimmed.starts_with("E   ")
        || has_exit_err
        || contains_cjk_error_outside_zero(trimmed, "错误")
        || trimmed.contains("异常")
        || contains_cjk_error_outside_zero(trimmed, "失败")
        || trimmed.contains("致命")
        || trimmed.contains("报错")
        || trimmed.contains("崩溃")
        || contains_cjk_error_outside_zero(trimmed, "エラー")
        || contains_cjk_error_outside_zero(trimmed, "失敗")
        || trimmed.contains("例外")
        || trimmed.contains("致命的");
    if is_hard {
        return SignalLevel::Error;
    }

    if lower.contains("warning:")
        || lower.contains("[warn]")
        || lower.contains("warn:")
        || trimmed.contains("警告:")
        || trimmed.contains("警告：")
    {
        return SignalLevel::Warning;
    }

    SignalLevel::None
}

pub(crate) fn classify_signal_line(trimmed: &str) -> SignalLevel {
    if trimmed.is_empty() {
        return SignalLevel::None;
    }
    let lower = trimmed.to_ascii_lowercase();
    classify_signal_line_lower(trimmed, &lower)
}

/// Backwards-compatible wrapper for the pre-0.1.3 boolean view: a line is
/// "critical" when it classifies as an error or a warning.
#[allow(dead_code)] // kept for parity with the pre-0.1.3 internal API
fn is_critical_signal_line(trimmed: &str) -> bool {
    classify_signal_line(trimmed) != SignalLevel::None
}

fn is_build_chatter(trimmed: &str) -> bool {
    let lower = trimmed.to_ascii_lowercase();
    is_build_chatter_shape(trimmed, &lower)
}

fn is_passing_test_line(trimmed: &str) -> bool {
    let lower = trimmed.to_ascii_lowercase();
    is_passing_test_shape(trimmed, &lower)
}

/// Deterministic noise compressor: folds build/test chatter and exact
/// duplicates while preserving failure/error/panic diagnostics.
pub fn fold_compact(input: &str) -> String {
    let raw_lines: Vec<&str> = input.lines().collect();
    if raw_lines.is_empty() {
        return String::new();
    }
    let mut out: Vec<String> = Vec::with_capacity(raw_lines.len());
    let mut i = 0;
    while i < raw_lines.len() {
        let trimmed = raw_lines[i].trim();
        if is_build_chatter(trimmed) {
            let start = i;
            while i < raw_lines.len() && is_build_chatter(raw_lines[i].trim()) {
                i += 1;
            }
            let count = i - start;
            if count > 4 {
                out.push(format!("[folded {count} build/compile progress lines]"));
            } else {
                out.extend(raw_lines[start..i].iter().map(|l| l.to_string()));
            }
            continue;
        }
        if is_passing_test_line(trimmed) {
            let start = i;
            while i < raw_lines.len() && is_passing_test_line(raw_lines[i].trim()) {
                i += 1;
            }
            let count = i - start;
            if count > 5 {
                out.push(format!("[folded {count} passing test lines]"));
            } else {
                out.extend(raw_lines[start..i].iter().map(|l| l.to_string()));
            }
            continue;
        }
        let line = raw_lines[i];
        let mut rep = 1usize;
        while i + rep < raw_lines.len() && raw_lines[i + rep] == line {
            rep += 1;
        }
        out.push(line.to_string());
        if rep > 2 {
            out.push(format!("... [repeated {} more times]", rep - 1));
        } else if rep == 2 {
            out.push(line.to_string());
        }
        i += rep;
    }
    let mut joined = out.join("\n");
    if input.ends_with('\n') && !joined.is_empty() {
        joined.push('\n');
    }
    joined
}

// ---------------------------------------------------------------------------
// Fence tracking / fence-safe truncation (code port of upstream digest.rs)
// ---------------------------------------------------------------------------

pub(crate) fn fence_marker(line: &str) -> Option<(u8, usize)> {
    let trimmed = line.trim_start_matches(' ');
    let indent = line.len() - trimmed.len();
    if indent > 3 {
        return None;
    }
    let first = *trimmed.as_bytes().first()?;
    if first != b'`' && first != b'~' {
        return None;
    }
    let count = trimmed.bytes().take_while(|&b| b == first).count();
    if count >= 3 {
        Some((first, count))
    } else {
        None
    }
}

#[derive(Default, Clone, Debug)]
pub(crate) struct FenceTracker {
    active: Option<(u8, usize)>,
}

impl FenceTracker {
    pub(crate) fn feed_line(&mut self, line: &str) -> bool {
        let clean = line.trim_end_matches('\r');
        if let Some((fc, flen)) = self.active {
            if let Some((c, len)) = fence_marker(clean) {
                let after = clean.trim_start_matches(' ')[len..].trim();
                if c == fc && len >= flen && after.is_empty() {
                    self.active = None;
                }
            }
            return true;
        }
        if let Some((fc, flen)) = fence_marker(clean) {
            if fc == b'`' && clean.trim_start_matches(' ')[flen..].contains('`') {
                return false;
            }
            self.active = Some((fc, flen));
            return true;
        }
        false
    }

    pub(crate) fn closing_fence(&self) -> Option<String> {
        self.active
            .map(|(fc, flen)| std::iter::repeat_n(fc as char, flen).collect())
    }
}

pub fn truncate_utf8_fence_safe(text: &str, max_bytes: usize) -> String {
    if max_bytes == 0 {
        return String::new();
    }
    if text.len() <= max_bytes {
        return text.to_string();
    }
    let mut limit = max_bytes;
    for _ in 0..3 {
        let cut = floor_char_boundary(text, limit);
        let snapped = if let Some(nl) = text[..cut].rfind('\n') {
            if nl >= cut / 3 {
                nl
            } else {
                cut
            }
        } else {
            cut
        };
        let prefix = text[..snapped].trim_end_matches('\r');
        let mut ft = FenceTracker::default();
        for line in prefix.lines() {
            ft.feed_line(line);
        }
        if let Some(close) = ft.closing_fence() {
            let need = close.len() + 1;
            if prefix.len() + need <= max_bytes {
                return format!("{prefix}\n{close}");
            }
            if max_bytes > need {
                limit = max_bytes - need;
                continue;
            }
            return text[..floor_char_boundary(text, max_bytes)].to_string();
        }
        return prefix.to_string();
    }
    text[..floor_char_boundary(text, max_bytes)].to_string()
}

// ---------------------------------------------------------------------------
// Structural map ("smart_digest", reduced port)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct Section {
    /// 1-based, inclusive
    pub start_line: usize,
    /// 1-based, inclusive
    pub end_line: usize,
    pub heading: String,
    #[allow(dead_code)] // kept for API parity with upstream Chunk::preview
    pub preview: String,
}

fn parse_atx_heading(line: &str) -> Option<(u8, String)> {
    let t = line.trim_start();
    let hashes = t.bytes().take_while(|&b| b == b'#').count();
    if (1..=6).contains(&hashes) && t.as_bytes().get(hashes) == Some(&b' ') {
        Some((hashes as u8, t.to_string()))
    } else {
        None
    }
}

fn log_level_of(line: &str) -> Option<&'static str> {
    let up = line.to_ascii_uppercase();
    for lvl in ["ERROR", "WARN", "FATAL", "PANIC", "TRACE"] {
        if up.contains(lvl) {
            return Some(match lvl {
                "ERROR" => "ERROR",
                "WARN" => "WARN",
                "FATAL" => "FATAL",
                "PANIC" => "PANIC",
                _ => "TRACE",
            });
        }
    }
    None
}

fn preview_of(line: &str) -> String {
    let t = line.trim();
    if t.chars().count() <= 72 {
        t.to_string()
    } else {
        let cut = floor_char_boundary(t, 71);
        format!("{}…", &t[..cut])
    }
}

/// Split text into sections: a new section starts at an ATX heading, at a
/// change of dominant log level, or after a long run of identical lines
/// (which is folded into a single section). Line numbers are 1-based.
pub fn parse_sections(text: &str) -> Vec<Section> {
    let lines: Vec<&str> = text.lines().collect();
    if lines.is_empty() {
        return Vec::new();
    }
    let mut sections: Vec<Section> = Vec::new();
    let mut start = 0usize; // 0-based index of the current section's first line
                            // Heading captured when the current section started. The full (trimmed)
                            // first line is kept so `--section` lookup works on long headings too
                            // (fact-check round 1, finding 10).
    let mut cur_heading = lines[0].trim().to_string();
    let mut cur_level: Option<&'static str> = None;
    for i in 1..lines.len() {
        let mut boundary: Option<String> = None;
        if parse_atx_heading(lines[i]).is_some() {
            boundary = Some(lines[i].trim().to_string());
            cur_level = None;
        } else if lines[i] == lines[i - 1] && !lines[i].trim().is_empty() {
            // identical-line run: keep together, do not split
        } else if let Some(lvl) = log_level_of(lines[i]) {
            if cur_level != Some(lvl) {
                // only split on level changes after a run of >=3 lines,
                // to avoid one section per log line
                if i - start >= 3 {
                    boundary = Some(format!("[{lvl}] {}", lines[i].trim()));
                }
                cur_level = Some(lvl);
            }
        }
        if let Some(new_heading) = boundary {
            sections.push(Section {
                start_line: start + 1,
                end_line: i, // (i-1 zero-based) + 1
                heading: cur_heading.clone(),
                preview: preview_of(lines[start]),
            });
            start = i;
            cur_heading = new_heading;
        }
    }
    sections.push(Section {
        start_line: start + 1,
        end_line: lines.len(),
        heading: cur_heading,
        preview: preview_of(lines[start]),
    });
    sections
}

/// Position of the first occurrence of `kw` that sits on identifier word
/// boundaries (same acceptance rule as has_signal_word), or None.
fn find_signal_word(trimmed: &str, lower: &str, kw: &str, suffixes: &[&str]) -> Option<usize> {
    let raw_bytes = trimmed.as_bytes();
    let lower_bytes = lower.as_bytes();
    if raw_bytes.len() != lower_bytes.len() {
        return None;
    }
    let mut start = 0usize;
    while let Some(rel) = lower[start..].find(kw) {
        let pos = start + rel;
        let base_end = pos + kw.len();
        for suf in suffixes {
            if lower[base_end..].starts_with(suf) {
                let end = base_end + suf.len();
                if is_ident_word_boundary(raw_bytes, lower_bytes, pos, end) {
                    return Some(pos);
                }
            }
        }
        start = pos + 1;
    }
    None
}

/// Preview for a diagnostic entry: short lines verbatim; for long lines,
/// a window centered on the first signal keyword, so the entry shows the
/// error itself rather than an unrelated line head (upstream's "error
/// blocks with context" idea, reduced to a single-line window).
fn diag_preview(line: &str) -> String {
    let t = line.trim();
    if t.chars().count() <= 72 {
        return t.to_string();
    }
    let lower = t.to_ascii_lowercase();
    let mut anchor: Option<usize> = None;
    // Anchor only on occurrences the classifier itself would accept
    // (identifier word boundaries), never on substrings inside other
    // words such as "error_handling" (fact-check 0.1.3 round 2).
    for (kw, suffixes) in [
        ("error", &["", "s"][..]),
        ("fatal", &[""][..]),
        ("panic", &["", "s", "ked", "king"][..]),
        ("failed", &[""][..]),
        ("failure", &["", "s"][..]),
        ("exception", &["", "s"][..]),
        ("traceback", &[""][..]),
        ("warning", &["", "s"][..]),
        ("warn", &["", "s", "ing"][..]),
    ] {
        if let Some(p) = find_signal_word(t, &lower, kw, suffixes) {
            anchor = Some(anchor.map_or(p, |a: usize| a.min(p)));
        }
    }
    if anchor.is_none() {
        for kw in ["エラー", "失敗", "例外", "致命", "警告"] {
            if let Some(p) = t.find(kw) {
                anchor = Some(p);
                break;
            }
        }
    }
    let Some(a) = anchor else {
        return preview_of(t);
    };
    let start = floor_char_boundary(t, a.saturating_sub(16));
    let end = ceil_char_boundary(t, (start + 68).min(t.len()));
    let mut out = String::new();
    if start > 0 {
        out.push('…');
    }
    out.push_str(&t[start..end]);
    if end < t.len() {
        out.push('…');
    }
    out
}

/// Render error/warning lines that fall OUTSIDE the lead excerpt, so the
/// most actionable lines of a long log survive distillation even when
/// they sit at the very end. Errors are rendered first and warnings only
/// with the diagnostic budget that remains — the priority order of
/// upstream commit 46dae40 ("prioritize error blocks with context over
/// warnings in log compaction"), adapted to this map-based digest.
/// `skip_lines` is the number of leading source lines already shown
/// verbatim in the lead. Returns an empty string when there is nothing
/// to surface or the budget is too small to be useful.
fn render_diagnostics(lines: &[&str], skip_lines: usize, budget: usize) -> String {
    if budget < 48 {
        return String::new();
    }
    let mut errors: Vec<String> = Vec::new();
    let mut warnings: Vec<String> = Vec::new();
    let mut err_total = 0usize;
    let mut warn_total = 0usize;
    for (i, line) in lines.iter().enumerate() {
        if i < skip_lines {
            continue;
        }
        match classify_signal_line(line.trim()) {
            SignalLevel::Error => {
                err_total += 1;
                if errors.len() < 12 {
                    errors.push(format!("L{}: {}", i + 1, diag_preview(line)));
                }
            }
            SignalLevel::Warning => {
                warn_total += 1;
                if warnings.len() < 6 {
                    warnings.push(format!("L{}: {}", i + 1, diag_preview(line)));
                }
            }
            SignalLevel::None => {}
        }
    }
    if err_total == 0 && warn_total == 0 {
        return String::new();
    }
    // Assemble errors first; drop warning entries, then error entries,
    // from the tail until the block fits its budget.
    loop {
        let mut out = String::new();
        if err_total > 0 {
            out.push_str(&format!("--- errors ({err_total}) ---\n"));
            out.push_str(&errors.join("\n"));
            if err_total > errors.len() {
                out.push_str(&format!("\n(+{} more)", err_total - errors.len()));
            }
        }
        if warn_total > 0 && !warnings.is_empty() {
            if !out.is_empty() {
                out.push_str("\n\n");
            }
            out.push_str(&format!("--- warnings ({warn_total}) ---\n"));
            out.push_str(&warnings.join("\n"));
            if warn_total > warnings.len() {
                out.push_str(&format!("\n(+{} more)", warn_total - warnings.len()));
            }
        }
        if out.len() <= budget {
            return out;
        }
        // Warnings always yield before errors: trim or drop the warning
        // block before touching error entries, so a fitting error block
        // is never discarded just because a warning came with it
        // (fact-check 0.1.3 round 1).
        if warnings.len() > 1 {
            warnings.pop();
        } else if !warnings.is_empty() {
            warnings.clear();
        } else if errors.len() > 1 {
            // Drop the single longest entry rather than the tail one:
            // one oversized preview must not starve later, fitting
            // errors out of the block entirely (fact-check 0.1.3
            // round 2). The "(+N more)" count stays truthful because
            // it is derived from err_total.
            let longest = errors
                .iter()
                .enumerate()
                .max_by_key(|(_, e)| e.len())
                .map(|(idx, _)| idx)
                .unwrap_or(0);
            errors.remove(longest);
        } else {
            return String::new();
        }
    }
}

/// Render the structural map for `text`, following upstream's format:
/// a lead excerpt, then `--- map (N lines · MB) ---` with one
/// `L<start>-<end> <heading>` line per section.
pub fn smart_digest(text: &str, budget_bytes: usize) -> String {
    if budget_bytes == 0 || text.len() <= budget_bytes {
        return text.to_string();
    }
    let total_lines = text.lines().count().max(1);
    if budget_bytes < 300 {
        let first = text
            .lines()
            .find(|l| !l.trim().is_empty())
            .unwrap_or("(empty)");
        let card = format!(
            "[{total_lines} lines · {}B] {}",
            text.len(),
            preview_of(first)
        );
        return truncate_utf8_fence_safe(&card, budget_bytes);
    }
    let sections = parse_sections(text);
    // Lead: first section verbatim (or first ~36% of budget).
    let lead_budget = (budget_bytes.saturating_mul(36) / 100).min(5_500);
    let lead_end_byte = {
        let mut acc = 0usize;
        let mut end = text.len();
        for (idx, line) in text.split_inclusive('\n').enumerate() {
            if idx >= 1 && acc + line.len() > lead_budget {
                end = acc;
                break;
            }
            acc += line.len();
        }
        end
    };
    let lead = truncate_utf8_fence_safe(text[..lead_end_byte].trim(), lead_budget);
    let all_lines: Vec<&str> = text.lines().collect();
    // Source lines FULLY covered by the rendered lead: lines terminated
    // by '\n' in the lead, plus the final line when it matches its
    // source line in full. Counting source bytes alone (the pre-0.1.3
    // approach from fact-check round 2, finding 10) overcounts when the
    // fence-safe truncation clips the lead's last line — a clipped line
    // is only partially shown, so neither the map skip nor diagnostics
    // may treat it as covered (fact-check 0.1.3 round 1).
    let lead_lines = {
        let mut n = lead.matches('\n').count();
        if !lead.is_empty() {
            let last = lead.rsplit('\n').next().unwrap_or("");
            let src = all_lines.get(n).copied().unwrap_or("");
            // The lead text was trimmed, so compare against the source
            // line with trailing whitespace removed as well; otherwise a
            // fully shown line that merely ends in spaces would count
            // as clipped (fact-check 0.1.3 round 2).
            if last == src.trim_end() {
                n += 1;
            }
        }
        n
    };
    let mut map = String::new();
    for s in &sections {
        if s.end_line <= lead_lines && sections.len() > 1 {
            continue; // fully shown in the lead
        }
        map.push_str(&format!("L{}-{} {}\n", s.start_line, s.end_line, s.heading));
    }
    // Diagnostics (errors first, then warnings) from beyond the lead,
    // capped at ~22% of the budget, so failures near the end of a long
    // log are visible without a retrieval round-trip.
    let diag_budget = (budget_bytes.saturating_mul(22) / 100).min(2_000);
    let diag = render_diagnostics(&all_lines, lead_lines, diag_budget);
    let header = format!("--- map ({total_lines} lines · {}B) ---\n", text.len());
    let mut out = String::new();
    out.push_str(&lead);
    if !diag.is_empty() {
        out.push_str("\n\n");
        out.push_str(&diag);
    }
    if !map.is_empty() {
        out.push_str("\n\n");
        out.push_str(&header);
        out.push_str(map.trim_end());
    }
    if out.len() > budget_bytes {
        truncate_utf8_fence_safe(&out, budget_bytes)
    } else {
        out
    }
}

// ---------------------------------------------------------------------------
// Retrieval over saved output (--lines / --find / --section)
// ---------------------------------------------------------------------------

pub fn extract_lines(text: &str, start: usize, end: usize) -> String {
    if start == 0 || end < start {
        return String::new();
    }
    let mut out = String::new();
    for (i, line) in text.lines().enumerate() {
        let n = i + 1;
        if n >= start && n <= end {
            out.push_str(&format!("L{n}: {line}\n"));
        }
        if n > end {
            break;
        }
    }
    out.trim_end_matches('\n').to_string()
}

pub fn extract_find(text: &str, pattern: &str, max_matches: usize) -> String {
    let mut hits: Vec<String> = Vec::new();
    for (i, line) in text.lines().enumerate() {
        if line.contains(pattern) {
            hits.push(format!("L{}: {}", i + 1, line));
            if hits.len() >= max_matches {
                break;
            }
        }
    }
    if hits.is_empty() {
        format!("no matches for '{pattern}'")
    } else {
        hits.join("\n")
    }
}

pub fn extract_section(text: &str, name: &str, budget_bytes: usize) -> String {
    let sections = parse_sections(text);
    let needle = name.to_ascii_lowercase();
    if let Some(s) = sections
        .iter()
        .find(|s| s.heading.to_ascii_lowercase().contains(&needle))
    {
        let body = extract_lines(text, s.start_line, s.end_line);
        return truncate_utf8_fence_safe(&body, budget_bytes.max(300));
    }
    format!("no section matching '{name}'")
}

/// Format a command result: if it fits the budget, return it (ANSI-stripped);
/// otherwise save the full text as a spill file and return the structural
/// map plus retrieval instructions. Returns (rendered, raw_bytes, spilled_id).
pub fn format_output(
    raw: &str,
    budget_bytes: usize,
    compact: bool,
) -> (String, usize, Option<String>) {
    let clean = strip_ansi(raw);
    let raw_bytes = clean.len();
    if budget_bytes == 0 {
        let body = if compact { fold_compact(&clean) } else { clean };
        return (body, raw_bytes, None);
    }
    if raw_bytes <= budget_bytes {
        let body = if compact { fold_compact(&clean) } else { clean };
        return (body, raw_bytes, None);
    }
    // Over budget: the spill ALWAYS stores the complete ANSI-stripped
    // transcript, and line numbers in the map refer to it. Compaction is
    // only an inline presentation for outputs that fit (fact-check round 1,
    // finding 8).
    match save_spill(&clean) {
        Ok((id, _path)) => {
            // Reserve room for a short, id-based retrieval hint FIRST, so a
            // small budget or a long cache path can never truncate the id
            // away (finding 9).
            let footer = format!(
                "\n[spill id: {id} — retrieve: `fastsh-linux get {id} --lines A-B | --find \"...\" | --section \"...\"`]"
            );
            if budget_bytes <= footer.len() + 16 {
                let card = format!("{footer}\n[{raw_bytes}B output spilled]");
                return (
                    truncate_utf8_fence_safe(&card, budget_bytes),
                    raw_bytes,
                    Some(id),
                );
            }
            let map_budget = budget_bytes - footer.len();
            let mut out = smart_digest(&clean, map_budget);
            out.push_str(&footer);
            if out.len() > budget_bytes {
                out = truncate_utf8_fence_safe(&out, budget_bytes);
            }
            (out, raw_bytes, Some(id))
        }
        Err(e) => {
            let note = format!("failed to save full output: {e}");
            (
                truncate_head_tail_strict(&clean, budget_bytes, &note),
                raw_bytes,
                None,
            )
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    // Tests that touch the spill cache share the process-global
    // XDG_CACHE_HOME variable, so they must not run concurrently.
    pub(crate) static CACHE_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[test]
    fn strips_csi_and_osc() {
        assert_eq!(strip_ansi("\x1b[31mred\x1b[0m plain"), "red plain");
        assert_eq!(
            strip_ansi("\x1b]8;;https://example.com\x07link\x1b]8;;\x07"),
            "link"
        );
        assert_eq!(strip_ansi("no escapes"), "no escapes");
    }

    #[test]
    fn utf8_truncation_never_splits_char_or_exceeds_budget() {
        let s = "あいうえお".repeat(100); // 3 bytes per char, 1500 bytes
        for budget in [1usize, 2, 3, 7, 50, 101, 299] {
            let out = truncate_head_tail_strict(&s, budget, "note");
            assert!(out.len() <= budget, "budget {budget}: got {}", out.len());
            assert!(std::str::from_utf8(out.as_bytes()).is_ok());
        }
        let out = truncate_utf8_fence_safe(&s, 50);
        assert!(out.len() <= 50);
    }

    #[test]
    fn fence_safe_cut_closes_open_fence() {
        let md = "# T\n\n```rust\nfn main() {}\nlet x = 1;\nlet y = 2;\n```\n";
        let cut = truncate_utf8_fence_safe(md, 30);
        assert!(cut.len() <= 30);
        assert_eq!(cut.matches("```").count() % 2, 0, "unbalanced: {cut}");
    }

    #[test]
    fn digest_of_long_log_is_within_budget_and_has_map() {
        let mut log = String::new();
        for i in 0..2000 {
            log.push_str(&format!(
                "2026-01-01T00:00:{:02} INFO worker tick {i}\n",
                i % 60
            ));
        }
        log.push_str("2026-01-01T01:00:00 ERROR disk full\n");
        let out = smart_digest(&log, 8_800);
        assert!(out.len() <= 8_800, "digest {} bytes", out.len());
        assert!(out.contains("--- map ("), "no map header: {out}");
        assert!(out.contains("L"), "no L-ranges");
        assert!(log.len() > out.len() * 4, "expected big compression");
    }

    #[test]
    fn digest_empty_and_small_passthrough() {
        assert_eq!(smart_digest("", 8_800), "");
        assert_eq!(smart_digest("hi\n", 8_800), "hi\n");
        assert_eq!(smart_digest("hi", 0), "hi");
    }

    #[test]
    fn extract_lines_find_section() {
        let doc = "# Alpha\none\ntwo\n# Beta\nthree error here\nfour\n";
        assert!(extract_lines(doc, 2, 3).contains("L2: one"));
        assert!(extract_find(doc, "error", 10).contains("L5:"));
        assert!(extract_section(doc, "Beta", 8_800).contains("three error here"));
        assert!(extract_section(doc, "Gamma", 8_800).contains("no section"));
    }

    #[test]
    fn classify_distinguishes_errors_warnings_and_noise() {
        assert_eq!(classify_signal_line("error: boom"), SignalLevel::Error);
        assert_eq!(
            classify_signal_line("warning: careful"),
            SignalLevel::Warning
        );
        assert_eq!(classify_signal_line("plain info line"), SignalLevel::None);
        // Word boundaries: keywords inside other words are not signals.
        assert_eq!(
            classify_signal_line("terror at the disco"),
            SignalLevel::None
        );
        assert_eq!(
            classify_signal_line("error_handling module loaded"),
            SignalLevel::None
        );
        // Zero counts are not failures.
        assert_eq!(
            classify_signal_line("test result: ok. 120 passed; 0 failed"),
            SignalLevel::None
        );
        assert_eq!(classify_signal_line("Errors: 0"), SignalLevel::None);
        assert_eq!(
            classify_signal_line("process exited with exit code 0"),
            SignalLevel::None
        );
        assert_eq!(
            classify_signal_line("process exited with exit code 1"),
            SignalLevel::Error
        );
        // Chatter shapes win over keywords inside crate names.
        assert_eq!(
            classify_signal_line("Compiling error_handling v1.0"),
            SignalLevel::None
        );
        // CJK keywords (upstream v1.4.0 classifier).
        assert_eq!(
            classify_signal_line("エラーが発生しました"),
            SignalLevel::Error
        );
        assert_eq!(
            classify_signal_line("警告: 容量が少なくなっています"),
            SignalLevel::Warning
        );
    }

    #[test]
    fn fold_compact_folds_chatter_with_signal_words_in_names() {
        // Up to 0.1.2 the substring "error" made these lines "critical",
        // so a run of them was never folded as build chatter.
        let mut s = String::new();
        for _ in 0..10 {
            s.push_str("Compiling error_handling v1.0\n");
        }
        let out = fold_compact(&s);
        assert!(
            out.contains("[folded 10 build/compile progress lines]"),
            "{out}"
        );
    }

    #[test]
    fn digest_surfaces_errors_beyond_the_lead() {
        let mut log = String::new();
        for i in 0..300 {
            log.push_str(&format!(
                "2026-01-01T00:{:02}:{:02} INFO worker tick {i} padding\n",
                (i / 60) % 60,
                i % 60
            ));
        }
        log.push_str("2026-01-01T01:00:00 ERROR disk full on /dev/sda\n");
        let out = smart_digest(&log, 4_000);
        assert!(out.len() <= 4_000, "digest {} bytes", out.len());
        assert!(out.contains("--- errors (1) ---"), "{out}");
        assert!(out.contains("L301:"), "{out}");
        assert!(out.contains("--- map ("), "{out}");
    }

    #[test]
    fn digest_surfaces_warnings_and_ranks_errors_first() {
        let mut log = String::new();
        for i in 0..300 {
            log.push_str(&format!(
                "2026-01-01T00:{:02}:{:02} INFO worker tick {i} padding\n",
                (i / 60) % 60,
                i % 60
            ));
        }
        log.push_str("2026-01-01T01:00:00 warning: cache almost full\n");
        log.push_str("2026-01-01T01:00:01 ERROR disk full on /dev/sda\n");
        let out = smart_digest(&log, 4_000);
        assert!(out.contains("--- warnings (1) ---"), "{out}");
        assert!(out.contains("--- errors (1) ---"), "{out}");
        let e = out.find("--- errors").unwrap();
        let w = out.find("--- warnings").unwrap();
        assert!(e < w, "errors must render before warnings: {out}");
    }

    #[test]
    fn digest_tiny_budget_keeps_error_over_warning() {
        // Budget 300 -> diagnostic budget 66B: the warning block must
        // yield so the fitting error block survives (fact-check 0.1.3
        // round 1).
        let mut log = String::new();
        for i in 0..25 {
            match i + 1 {
                19 => log.push_str("warning: cache almost full\n"),
                20 => log.push_str("error: disk full\n"),
                n => log.push_str(&format!("2026-01-01T00:00 INFO tick {n} pad\n")),
            }
        }
        let out = smart_digest(&log, 300);
        assert!(out.len() <= 300, "digest {} bytes", out.len());
        assert!(out.contains("--- errors (1) ---"), "{out}");
        assert!(out.contains("L20:"), "{out}");
        assert!(!out.contains("--- warnings"), "{out}");
    }

    #[test]
    fn digest_surfaces_error_on_clipped_first_line() {
        // The first line exceeds the lead budget (108B) and its ERROR
        // keyword starts past the clip point: the lead shows only x's.
        // Diagnostics must not treat the line as covered, and the
        // diagnostic preview must window onto the keyword itself
        // (fact-check 0.1.3 rounds 1-2).
        let mut log = format!("{} ERROR disk full\n", "x".repeat(110));
        for i in 0..40 {
            log.push_str(&format!("2026-01-01T00:00 INFO tick {i} pad\n"));
        }
        let out = smart_digest(&log, 300);
        assert!(out.len() <= 300, "digest {} bytes", out.len());
        assert!(out.contains("--- errors (1) ---"), "{out}");
        assert!(out.contains("L1:"), "{out}");
        let diag_start = out.find("--- errors (1) ---").unwrap();
        let diag_block = out[diag_start..].split("--- map").next().unwrap();
        assert!(
            diag_block.contains("ERROR disk full"),
            "diagnostic preview must show the error itself: {diag_block}"
        );
    }

    #[test]
    fn digest_oversized_entry_does_not_starve_later_error() {
        // The first error's preview is oversized; the later short error
        // fits together with the "(+1 more)" note and must survive
        // (fact-check 0.1.3 round 2).
        let mut log = String::new();
        for i in 0..10 {
            log.push_str(&format!("2026-01-01T00:00 INFO tick {i} pad pad pad\n"));
        }
        log.push_str(&format!("{} ERROR boom {}\n", "x".repeat(50), "y".repeat(50)));
        log.push_str("error: disk full\n");
        let out = smart_digest(&log, 300);
        assert!(out.len() <= 300, "digest {} bytes", out.len());
        assert!(out.contains("--- errors (2) ---"), "{out}");
        assert!(out.contains("L12: error: disk full"), "{out}");
        assert!(out.contains("(+1 more)"), "{out}");
    }

    #[test]
    fn fold_compact_folds_repeats_but_keeps_errors() {
        let mut s = String::new();
        for _ in 0..10 {
            s.push_str("Compiling foo v1.0\n");
        }
        s.push_str("error: boom\n");
        let out = fold_compact(&s);
        assert!(out.contains("error: boom"));
        assert!(out.len() < s.len());
    }

    #[test]
    fn format_output_spills_when_over_budget() {
        let _guard = CACHE_LOCK.lock().unwrap();
        // Use a private cache dir for the test.
        std::env::set_var(
            "XDG_CACHE_HOME",
            std::env::temp_dir().join("fastsh-linux-test-cache"),
        );
        let big = "x line of text here\n".repeat(2000);
        let (out, raw, id) = format_output(&big, 8_800, false);
        assert_eq!(raw, big.len());
        assert!(out.len() <= 8_800);
        let id = id.expect("should spill");
        let loaded = load_spill(&id).unwrap();
        assert_eq!(loaded, big);
    }
    #[test]
    fn spill_ids_are_unique_across_calls() {
        let _guard = CACHE_LOCK.lock().unwrap();
        std::env::set_var(
            "XDG_CACHE_HOME",
            std::env::temp_dir().join("fastsh-linux-test-cache2"),
        );
        let (a, _) = save_spill("one").unwrap();
        let (b, _) = save_spill("two").unwrap();
        assert_ne!(a, b);
        assert_eq!(load_spill(&a).unwrap(), "one");
        assert_eq!(load_spill(&b).unwrap(), "two");
    }

    fn mode_of(path: &std::path::Path) -> u32 {
        use std::os::unix::fs::PermissionsExt;
        std::fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    fn fresh_cache_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "fastsh-linux-test-{tag}-{}",
            std::process::id()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::env::set_var("XDG_CACHE_HOME", &dir);
        dir
    }

    #[test]
    fn spill_file_and_dirs_are_owner_only() {
        let _guard = CACHE_LOCK.lock().unwrap();
        let base = fresh_cache_dir("perms");
        let (id, path) = save_spill("secret transcript").unwrap();
        assert_eq!(mode_of(&path), 0o600, "spill file mode");
        assert_eq!(mode_of(&spill_dir()), 0o700, "spill dir mode");
        assert_eq!(mode_of(&cache_dir()), 0o700, "cache dir mode");
        assert_eq!(load_spill(&id).unwrap(), "secret transcript");
        // A pre-existing loose directory is tightened on the next save.
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&spill_dir(), std::fs::Permissions::from_mode(0o755)).unwrap();
        save_spill("second").unwrap();
        assert_eq!(mode_of(&spill_dir()), 0o700, "pre-existing dir tightened");
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn load_rejects_symlinked_cache_dir_and_spill_file() {
        let _guard = CACHE_LOCK.lock().unwrap();
        // Case 1: cache dir is a symlink to a tree with readable content.
        let base = fresh_cache_dir("loadlink");
        let target = base.join("elsewhere");
        std::fs::create_dir_all(target.join("outputs")).unwrap();
        std::fs::write(target.join("outputs").join("out-x.txt"), "planted").unwrap();
        std::os::unix::fs::symlink(&target, base.join("fastsh-linux")).unwrap();
        let err = load_spill("out-x").unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput, "{err}");
        let _ = std::fs::remove_dir_all(&base);

        // Case 2: the spill file itself is a symlink.
        let base = fresh_cache_dir("filelink");
        let (id, path) = save_spill("real").unwrap();
        let secret = base.join("secret.txt");
        std::fs::write(&secret, "secret").unwrap();
        std::fs::remove_file(&path).unwrap();
        std::os::unix::fs::symlink(&secret, &path).unwrap();
        let err = load_spill(&id).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput, "{err}");
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn spill_rejects_symlinked_outputs_dir() {
        let _guard = CACHE_LOCK.lock().unwrap();
        let base = fresh_cache_dir("outlink");
        std::fs::create_dir_all(base.join("fastsh-linux")).unwrap();
        let target = base.join("elsewhere");
        std::fs::create_dir_all(&target).unwrap();
        std::os::unix::fs::symlink(&target, base.join("fastsh-linux").join("outputs")).unwrap();
        let err = save_spill("must not land in the target").unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput, "{err}");
        assert_eq!(std::fs::read_dir(&target).unwrap().count(), 0);
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn spill_rejects_symlinked_cache_dir() {
        let _guard = CACHE_LOCK.lock().unwrap();
        let base = fresh_cache_dir("symlink");
        // Plant a symlink where the tool's cache dir would be created.
        let target = base.join("elsewhere");
        std::fs::create_dir_all(&target).unwrap();
        std::os::unix::fs::symlink(&target, base.join("fastsh-linux")).unwrap();
        let err = save_spill("must not land in the target").unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidInput, "{err}");
        // Nothing may have been written through the link.
        assert_eq!(std::fs::read_dir(&target).unwrap().count(), 0);
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn spill_prunes_only_expired_spill_files() {
        let _guard = CACHE_LOCK.lock().unwrap();
        let base = fresh_cache_dir("expiry");
        let dir = ensure_spill_dir().unwrap();
        let old_spill = dir.join("out-1-2-3-0123456789abcdef.txt");
        std::fs::write(&old_spill, "old").unwrap();
        let other = dir.join("keep.txt");
        std::fs::write(&other, "not a spill").unwrap();
        // Look-alike name outside the generated namespace must survive too.
        let lookalike = dir.join("out-notes.txt");
        std::fs::write(&lookalike, "mine").unwrap();
        // A fresh, conforming spill must survive pruning.
        let fresh_spill = dir.join("out-9-9-9-0123456789abcdef.txt");
        std::fs::write(&fresh_spill, "fresh").unwrap();
        let old_time = SystemTime::now() - std::time::Duration::from_secs(SPILL_TTL_SECS + 3600);
        for p in [&old_spill, &other, &lookalike] {
            let f = std::fs::OpenOptions::new().write(true).open(p).unwrap();
            f.set_modified(old_time).unwrap();
        }
        save_spill("fresh").unwrap();
        assert!(!old_spill.exists(), "expired spill must be pruned");
        assert!(other.exists(), "non-spill files must never be pruned");
        assert!(lookalike.exists(), "look-alike names must never be pruned");
        assert!(fresh_spill.exists(), "fresh spills must survive pruning");
        let _ = std::fs::remove_dir_all(&base);
    }

    #[test]
    fn load_spill_rejects_paths() {
        let _guard = CACHE_LOCK.lock().unwrap();
        let _base = fresh_cache_dir("loadid");
        for bad in ["/etc/passwd", "../secret", "a/b", "..", ".", "", "x\\y", "a\0b"] {
            let err = load_spill(bad).unwrap_err();
            assert_eq!(
                err.kind(),
                std::io::ErrorKind::InvalidInput,
                "id {bad:?} must be rejected as a path, got {err}"
            );
        }
    }

    #[test]
    fn compact_spill_keeps_the_complete_transcript() {
        let _guard = CACHE_LOCK.lock().unwrap();
        std::env::set_var(
            "XDG_CACHE_HOME",
            std::env::temp_dir().join("fastsh-linux-test-cache3"),
        );
        let mut big = String::new();
        for i in 0..2000 {
            big.push_str(&format!("Compiling crate_{i} v1.0\n"));
        }
        let (_out, raw, id) = format_output(&big, 8_800, true);
        assert_eq!(raw, big.len());
        let id = id.expect("compact mode must still spill the full transcript");
        assert_eq!(load_spill(&id).unwrap(), big);
    }
}
