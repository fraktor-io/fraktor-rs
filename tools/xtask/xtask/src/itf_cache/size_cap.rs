// SPDX-License-Identifier: Apache-2.0
//! `xtask itf-cache size-cap` (#4084): no trace above 1 MiB without a row in
//! `docs/verification/itf-cache-size-cap.lock`, and no row that is new, raised or stale. A
//! row whose trace nobody has fetched yet is not stale while a manifest names the trace (#4205).

use std::{
  collections::{BTreeMap, BTreeSet},
  env, fs, io,
  path::{Path, PathBuf},
};

use itf_cache_domain::{
  ratchet_verdict, size_cap_verdict, RatchetVerdict, SizeCapVerdict, TRACE_CAP_BYTES, TRACE_DIR_REL,
};

use super::{
  manifest_dir::{collect_files, load_manifests},
  DEFAULT_MANIFEST_DIR_REL,
};
use crate::mbt_replay_policy::git_diff::{git_cmd, git_show, resolve_base};

const LOCK_REL: &str = "docs/verification/itf-cache-size-cap.lock";
const TRACE_SUFFIX: &str = ".itf.json";
const LOCK_HEADER: &str = "# Traces above 1 MiB (1048576 bytes) of `xtask itf-cache size-cap` (#4084): <path> \
                           <max-bytes>.\n# Rows only go and ceilings only fall. Write it with `xtask itf-cache \
                           size-cap --write-lock`.\n";

/// Options for `xtask itf-cache size-cap`.
pub(crate) struct SizeCapOptions {
  pub(crate) root:       PathBuf,
  pub(crate) base:       Option<String>,
  pub(crate) no_base:    bool,
  pub(crate) write_lock: bool,
}

/// Sizes in bytes by repository-relative trace path.
type Sizes = BTreeMap<String, u64>;

fn is_trace_path(path: &str) -> bool {
  path.strip_prefix(TRACE_DIR_REL).is_some_and(|rest| rest.starts_with('/')) && path.ends_with(TRACE_SUFFIX)
}

fn trace_sizes(root: &Path) -> Result<Sizes, String> {
  let mut paths = Vec::new();
  collect_files(root, TRACE_DIR_REL, &mut paths)?;
  let traces = paths.into_iter().filter(|path| is_trace_path(path));
  traces
    .map(|path| match fs::metadata(root.join(&path)) {
      | Ok(metadata) => Ok((path, metadata.len())),
      | Err(err) => Err(format!("inspect `{path}`: {err}")),
    })
    .collect()
}

/// Parses `<path> <max-bytes>` rows in ascending order of their paths. Lines that start with `#`
/// are comments.
fn parse_lock(text: &str, name: &str) -> Result<Sizes, String> {
  let mut rows = Sizes::new();
  for (index, line) in text.lines().enumerate().filter(|(_, line)| !line.starts_with('#')) {
    let malformed = |fault: &str| format!("[MALFORMED_ROW] {name}:{}: {fault}: `{line}`", index + 1);
    let (path, ceiling) = line.split_once(' ').ok_or_else(|| malformed("expected `<path> <max-bytes>`"))?;
    let bytes = ceiling.parse::<u64>().map_err(|_| malformed("the ceiling is not a number of bytes"))?;
    if bytes.to_string() != ceiling || !is_trace_path(path) {
      return Err(malformed("expected `itf-cache/traces/….itf.json <max-bytes>`"));
    }
    if rows.last_key_value().is_some_and(|(last, _)| last.as_str() >= path) {
      return Err(malformed("rows must be sorted by path without duplicates"));
    }
    rows.insert(path.to_owned(), bytes);
  }
  Ok(rows)
}

/// The rows of the lockfile, or `None` when it does not exist.
fn load_lock(root: &Path) -> Result<Option<Sizes>, String> {
  match fs::read_to_string(root.join(LOCK_REL)) {
    | Ok(text) => parse_lock(&text, LOCK_REL).map(Some),
    | Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(None),
    | Err(err) => Err(format!("read {LOCK_REL}: {err}")),
  }
}

fn oversized(sizes: Sizes) -> Sizes {
  sizes.into_iter().filter(|(_, bytes)| *bytes > TRACE_CAP_BYTES).collect()
}

/// The ceilings that `base` allows: the rows of its lockfile, or the sizes of its traces when it
/// has no lockfile yet.
fn base_ceilings(root: &Path, base: &str) -> Result<Sizes, String> {
  if let Some(text) = git_show(root, base, LOCK_REL)? {
    return parse_lock(&text, &format!("{base}:{LOCK_REL}"));
  }
  let output = git_cmd(root, &["ls-tree", "-r", "-l", "-z", base, "--", TRACE_DIR_REL])?;
  if !output.status.success() {
    return Err(format!("git ls-tree {base}: {}", String::from_utf8_lossy(&output.stderr).trim()));
  }
  let listing = String::from_utf8_lossy(&output.stdout);
  let mut sizes = Sizes::new();
  for entry in listing.split('\0').filter(|entry| !entry.is_empty()) {
    // `<mode> blob <object> <size>\t<path>`
    let parsed = entry.split_once('\t').and_then(|(meta, path)| {
      let size = meta.split_whitespace().nth(3)?.parse::<u64>().ok()?;
      Some((path.to_owned(), size))
    });
    let (path, size) = parsed.ok_or_else(|| format!("git ls-tree {base}: unexpected entry `{entry}`"))?;
    sizes.insert(path, size);
  }
  Ok(oversized(sizes))
}

/// The traces that the manifests name, or none when the repository has no manifests.
fn named_traces(root: &Path) -> Result<BTreeSet<String>, String> {
  if !root.join(DEFAULT_MANIFEST_DIR_REL).is_dir() {
    return Ok(BTreeSet::new());
  }
  let manifest = load_manifests(root, DEFAULT_MANIFEST_DIR_REL)?.manifest;
  Ok(manifest.entries.into_values().map(|entry| entry.trace).collect())
}

fn size_fault(path: &str, bytes: Option<u64>, named: bool, row: Option<u64>) -> Option<String> {
  let (size, ceiling) = (bytes.unwrap_or(0), row.unwrap_or(0));
  let (code, detail) = match size_cap_verdict(bytes, named, TRACE_CAP_BYTES, row) {
    | SizeCapVerdict::Within | SizeCapVerdict::Frozen | SizeCapVerdict::Unfetched => return None,
    | SizeCapVerdict::Unlocked => (
      "UNLOCKED_TRACE",
      format!(
        "{size} bytes are above the cap of {TRACE_CAP_BYTES}; generate a smaller trace (fewer `max_steps` or traces)"
      ),
    ),
    | SizeCapVerdict::CeilingExceeded => {
      ("CEILING_EXCEEDED", format!("{size} bytes are above the frozen ceiling of {ceiling}"))
    },
    | SizeCapVerdict::StaleRow => {
      ("STALE_ROW", format!("the trace is gone or within the cap; delete its row from {LOCK_REL}"))
    },
    | SizeCapVerdict::NeedlessRow => {
      ("NEEDLESS_ROW", format!("the ceiling {ceiling} is within the cap; delete the row from {LOCK_REL}"))
    },
  };
  Some(format!("[{code}] {path}: {detail}"))
}

fn ratchet_fault(path: &str, ceiling: u64, allowed: Option<u64>, base: &str) -> Option<String> {
  match ratchet_verdict(ceiling, allowed) {
    | RatchetVerdict::Held => None,
    | RatchetVerdict::Added => {
      Some(format!("[ROW_ADDED] {path}: `{base}` has no trace above the cap here; {LOCK_REL} takes no new row"))
    },
    | RatchetVerdict::Raised => Some(format!(
      "[CEILING_RAISED] {path}: the ceiling {ceiling} is above the {} bytes of `{base}`",
      allowed.unwrap_or(0)
    )),
  }
}

fn in_ci() -> bool {
  env::var("GITHUB_ACTIONS").as_deref() == Ok("true")
}

fn warn_about_rows(rows: &Sizes) {
  for (path, ceiling) in rows {
    eprintln!("warning[itf-cache-size-cap]: {path}: frozen above 1 MiB with a ceiling of {ceiling} bytes");
  }
  let (code, message) = if rows.is_empty() {
    ("empty-itf-cache-size-cap-lock", format!("{LOCK_REL} has no row left; delete it"))
  } else {
    let (count, total) = (rows.len(), rows.values().sum::<u64>());
    (
      "itf-cache-size-cap",
      format!("{count} trace(s) with up to {total} bytes stay above 1 MiB in {LOCK_REL}; burn them down to 0"),
    )
  };
  eprintln!("warning[{code}]: {message}");
  if in_ci() {
    println!("::warning file={LOCK_REL},title=ITF cache size cap::{message}");
  }
}

fn write_lock(root: &Path, sizes: Sizes) -> Result<(), String> {
  // The size of a trace that is not there is not known, and its row would be lost.
  if let Some(path) = named_traces(root)?.iter().find(|path| !sizes.contains_key(*path)) {
    return Err(format!("itf-cache size-cap: `{path}` is missing; run `xtask itf-cache fetch` before `--write-lock`"));
  }
  let rows = oversized(sizes);
  let lines: String = rows.iter().map(|(path, bytes)| format!("{path} {bytes}\n")).collect();
  fs::write(root.join(LOCK_REL), format!("{LOCK_HEADER}{lines}")).map_err(|err| format!("write {LOCK_REL}: {err}"))?;
  println!("itf-cache size-cap: wrote {} row(s) to {LOCK_REL}", rows.len());
  Ok(())
}

/// Checks every trace against the cap and every row of the lockfile against its trace and against
/// the base commit.
pub(crate) fn run_size_cap(options: &SizeCapOptions) -> Result<(), String> {
  let root = options.root.as_path();
  let sizes = trace_sizes(root)?;
  if options.write_lock {
    return write_lock(root, sizes);
  }
  let lock = load_lock(root)?;
  let rows = lock.clone().unwrap_or_default();

  let named = named_traces(root)?;
  let paths: BTreeSet<&String> = sizes.keys().chain(rows.keys()).collect();
  let judge = |path: &String| size_fault(path, sizes.get(path).copied(), named.contains(path), rows.get(path).copied());
  let mut faults: Vec<String> = paths.into_iter().filter_map(judge).collect();
  if let Some(base) = resolve_base(root, options.base.as_deref(), options.no_base)? {
    let allowed = base_ceilings(root, &base)?;
    faults.extend(
      rows.iter().filter_map(|(path, ceiling)| ratchet_fault(path, *ceiling, allowed.get(path).copied(), &base)),
    );
  } else if in_ci() && !options.no_base {
    return Err("itf-cache size-cap: no base commit in CI; fetch it, or the lockfile could grow unseen".to_owned());
  }

  for fault in &faults {
    eprintln!("{fault}");
  }
  if lock.is_some() {
    warn_about_rows(&rows);
  }
  if !faults.is_empty() {
    return Err(format!("itf-cache size-cap: {} fault(s)", faults.len()));
  }
  println!("itf-cache size-cap: ok ({} traces, {} frozen above {TRACE_CAP_BYTES} bytes)", sizes.len(), rows.len());
  let unfetched = named.iter().filter(|path| !sizes.contains_key(*path)).count();
  if unfetched > 0 {
    println!("itf-cache size-cap: {unfetched} trace(s) are not fetched, so their sizes were not checked");
  }
  Ok(())
}
