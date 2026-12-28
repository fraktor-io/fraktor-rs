// SPDX-License-Identifier: Apache-2.0
//! Reusable Lean Layer 1 key, digest, probe, and seal operations (#1336, #2129).
//!
//! Shared by the standalone `lean-layer1` CI binary and `xtask`'s local single-target Lean
//! check/lint commands so both enforce the exact same key and content-digest contract.

use std::{
  env,
  error::Error,
  ffi::OsStr,
  fs::{self, File},
  io::Read,
  path::{Component, Path, PathBuf},
  process::Command,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Mutex,
  },
  thread,
};

pub use lean_layer1_domain::{decide, lean_threads, Decision, Probe, Quota};
use sha2::{Digest, Sha256};

pub type Res<T> = Result<T, Box<dyn Error>>;

pub const WORKFLOW: &str = ".github/workflows/lean-verify.yml";
pub const LEAN_DIR: &str = "tools/lean";
/// The workflow-level pins that select the Aeneas release, in the order they enter the key.
const PINS: [&str; 3] = ["AENEAS_RELEASE_TAG", "AENEAS_SHA256", "AENEAS_LEAN_BUILD_SHA256"];
/// Files the writer adds to a sealed tree; the digest covers everything else.
const SEAL_FILES: [&str; 2] = ["KEY", "DIGEST"];

/// Result of `probe_store` for a repository checkout.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoreProbe {
  pub key:       Option<String>,
  pub dir:       PathBuf,
  pub decision:  Decision,
  pub key_error: Option<String>,
}

/// Read-only search paths discovered inside a sealed Layer 1 tree `<store>/<key>`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Layer1Paths {
  pub olean_dirs:    Vec<PathBuf>,
  pub lib_dirs:      Vec<PathBuf>,
  pub lean_bin:      Option<PathBuf>,
  pub toolchain_dir: PathBuf,
}

#[cfg(unix)]
fn trim_trailing_slashes(home: &OsStr) -> PathBuf {
  use std::os::unix::ffi::OsStrExt;
  let mut bytes = home.as_bytes();
  while bytes.len() > 1 && bytes.last() == Some(&b'/') {
    bytes = &bytes[..bytes.len() - 1];
  }
  PathBuf::from(OsStr::from_bytes(bytes))
}

#[cfg(not(unix))]
fn trim_trailing_slashes(home: &OsStr) -> PathBuf {
  match home.to_str() {
    | Some(s) => {
      let trimmed = s.trim_end_matches(['/', '\\']);
      if trimmed.is_empty() && !s.is_empty() {
        PathBuf::from(s)
      } else {
        PathBuf::from(trimmed)
      }
    },
    | None => PathBuf::from(home),
  }
}

fn os_str_bytes(s: &OsStr) -> &[u8] {
  #[cfg(unix)]
  {
    use std::os::unix::ffi::OsStrExt;
    s.as_bytes()
  }
  #[cfg(not(unix))]
  {
    s.as_encoded_bytes()
  }
}

#[cfg(unix)]
fn file_exec_flag(meta: &fs::Metadata) -> &'static str {
  use std::os::unix::fs::PermissionsExt;
  if meta.permissions().mode() & 0o111 != 0 {
    "x"
  } else {
    "-"
  }
}

#[cfg(not(unix))]
fn file_exec_flag(_meta: &fs::Metadata) -> &'static str {
  "-"
}

/// Creates a directory symlink at `dst` pointing to `src`.
#[cfg(unix)]
pub fn symlink_dir(src: &Path, dst: &Path) -> std::io::Result<()> {
  std::os::unix::fs::symlink(src, dst)
}

/// Creates a directory symlink at `dst` pointing to `src`.
#[cfg(windows)]
pub fn symlink_dir(src: &Path, dst: &Path) -> std::io::Result<()> {
  std::os::windows::fs::symlink_dir(src, dst)
}

/// Creates a directory symlink at `dst` pointing to `src`.
#[cfg(not(any(unix, windows)))]
pub fn symlink_dir(_src: &Path, _dst: &Path) -> std::io::Result<()> {
  Err(std::io::Error::new(std::io::ErrorKind::Unsupported, "directory symlinks are not supported on this platform"))
}

/// Gives the owner write permission on every file and directory under `dir`, or takes write
/// permission from everyone. Symlinks are not followed. The digest does not cover these bits.
/// `dir` itself loses write permission last, so a read-only `dir` means that the whole tree is
/// done.
#[cfg(unix)]
pub fn set_tree_writable(dir: &Path, writable: bool) -> std::io::Result<()> {
  use std::os::unix::fs::PermissionsExt;
  let meta = fs::symlink_metadata(dir)?;
  if meta.file_type().is_symlink() {
    return Ok(());
  }
  let mode = meta.permissions().mode();
  if writable && mode & 0o200 == 0 {
    fs::set_permissions(dir, fs::Permissions::from_mode(mode | 0o200))?;
  }
  if meta.is_dir() {
    for entry in fs::read_dir(dir)? {
      set_tree_writable(&entry?.path(), writable)?;
    }
  }
  if !writable && mode & 0o222 != 0 {
    fs::set_permissions(dir, fs::Permissions::from_mode(mode & !0o222))?;
  }
  Ok(())
}

/// Takes write permission from every file under `dir`. The directories stay writable, so the owner
/// can still delete the tree.
#[cfg(unix)]
fn protect_files(dir: &Path) -> std::io::Result<()> {
  for entry in fs::read_dir(dir)? {
    let entry = entry?;
    let kind = entry.file_type()?;
    if kind.is_dir() {
      protect_files(&entry.path())?;
    } else if kind.is_file() {
      set_tree_writable(&entry.path(), false)?;
    }
  }
  Ok(())
}

/// Seeding and sealing run on Unix hosts only.
#[cfg(not(unix))]
pub fn set_tree_writable(_dir: &Path, _writable: bool) -> std::io::Result<()> {
  Ok(())
}

#[cfg(not(unix))]
fn protect_files(_dir: &Path) -> std::io::Result<()> {
  Ok(())
}

fn normalize_lexical(path: &Path) -> PathBuf {
  let mut out = PathBuf::new();
  for comp in path.components() {
    match comp {
      | Component::CurDir => {},
      | Component::ParentDir => {
        if matches!(out.components().next_back(), Some(Component::Normal(_))) {
          out.pop();
        } else if !matches!(out.components().next_back(), Some(Component::RootDir | Component::Prefix(_))) {
          out.push(comp.as_os_str());
        }
      },
      | other => out.push(other.as_os_str()),
    }
  }
  out
}

/// Resolves a potentially relative path against the current working directory and normalizes
/// `.` / `..` segments without requiring the target path to already exist.
pub fn absolutize_path(path: &Path) -> Result<PathBuf, String> {
  let joined = if path.is_absolute() {
    path.to_path_buf()
  } else {
    env::current_dir().map_err(|e| format!("failed to determine current directory: {e}"))?.join(path)
  };
  Ok(normalize_lexical(&joined))
}

/// Resolves the local Layer 1 store directory from `FRAKTOR_LEAN_LAYER1_STORE` or
/// `$HOME/.cache/lean/layer1`, always returning an absolute path.
pub fn resolve_local_store(
  explicit: Option<&Path>,
  env_override: Option<&OsStr>,
  home: Option<&OsStr>,
) -> Result<PathBuf, String> {
  let raw = if let Some(path) = explicit {
    path.to_path_buf()
  } else if let Some(raw) = env_override.filter(|v| !v.is_empty()) {
    PathBuf::from(raw)
  } else {
    let home_raw = home.filter(|v| !v.is_empty()).ok_or("HOME is unset and FRAKTOR_LEAN_LAYER1_STORE is not set")?;
    trim_trailing_slashes(home_raw).join(".cache/lean/layer1")
  };
  absolutize_path(&raw)
}

/// The value of a top-level `env:` pin of the Lean workflow, for this machine's architecture.
pub fn pin(workflow: &str, name: &str) -> Res<String> {
  let name = if env::consts::ARCH == "aarch64" && name != "AENEAS_RELEASE_TAG" {
    format!("{name}_ARM64")
  } else {
    name.to_string()
  };
  let prefix = format!("  {name}: ");
  let mut values = workflow.lines().filter_map(|line| line.strip_prefix(&prefix));
  match (values.next(), values.next()) {
    | (Some(value), None) if !value.trim().is_empty() => Ok(value.trim().to_string()),
    | _ => Err(format!("{WORKFLOW} must pin {name} exactly once").into()),
  }
}

fn sha256_hex(bytes: &[u8]) -> String {
  hex(&Sha256::digest(bytes))
}

fn hex(bytes: &[u8]) -> String {
  bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// One key for the writer and the job: the architecture, the Aeneas pins, and the contents of
/// `lean-toolchain` and `lake-manifest.json`. A new key never reuses an old tree.
pub fn key(root: &Path) -> Res<String> {
  let workflow = fs::read_to_string(root.join(WORKFLOW))?;
  let mut input = format!("arch={}\n", env::consts::ARCH);
  for name in PINS {
    input.push_str(&format!("{}={}\n", name.to_ascii_lowercase(), pin(&workflow, name)?));
  }
  for file in ["lean-toolchain", "lake-manifest.json"] {
    let path = root.join(LEAN_DIR).join(file);
    input
      .push_str(&format!("{file}={}\n", sha256_hex(&fs::read(&path).map_err(|e| format!("{}: {e}", path.display()))?)));
  }
  Ok(format!("v1-{}-{}", env::consts::ARCH, sha256_hex(input.as_bytes())))
}

/// The key the tree is sealed for, then every entry under `dir` except the seal files, sorted by
/// path, with each regular file's SHA-256, its executable bit and each symlink's target. Symlinks
/// are never followed. Binding the key means a tree moved under another key and given that key's
/// `KEY` file still fails.
pub fn tree_digest(dir: &Path, key: &str) -> Res<String> {
  let mut entries = Vec::new();
  walk(dir, Path::new(""), &mut entries)?;
  entries.sort_by(|a, b| os_str_bytes(a.0.as_os_str()).cmp(os_str_bytes(b.0.as_os_str())));
  let files: Vec<usize> = (0..entries.len()).filter(|&i| entries[i].1 == Kind::File).collect();
  let hashes = Mutex::new(vec![String::new(); entries.len()]);
  let next = AtomicUsize::new(0);
  let workers = thread::available_parallelism().map_or(1, |n| n.get());
  thread::scope(|scope| -> Res<()> {
    let handles: Vec<_> = (0..workers)
      .map(|_| {
        scope.spawn(|| -> Result<(), String> {
          loop {
            let Some(&i) = files.get(next.fetch_add(1, Ordering::Relaxed)) else { return Ok(()) };
            let path = dir.join(&entries[i].0);
            let hash = file_sha256(&path).map_err(|e| format!("{}: {e}", path.display()))?;
            hashes.lock().map_err(|_| "poisoned")?[i] = hash;
          }
        })
      })
      .collect();
    for handle in handles {
      handle.join().map_err(|_| "hash worker panicked")??;
    }
    Ok(())
  })?;
  let hashes = hashes.into_inner().map_err(|_| "poisoned")?;
  let mut all = Sha256::new();
  all.update(b"key\0");
  all.update(key.as_bytes());
  all.update(b"\n");
  for (i, (path, kind, detail)) in entries.iter().enumerate() {
    let detail = if *kind == Kind::File { format!("{detail}:{}", hashes[i]) } else { detail.clone() };
    all.update(kind.tag());
    all.update(b"\0");
    all.update(detail.as_bytes());
    all.update(b"\0");
    all.update(os_str_bytes(path.as_os_str()));
    all.update(b"\n");
  }
  Ok(hex(&all.finalize()))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
  Dir,
  File,
  Link,
}

impl Kind {
  fn tag(self) -> &'static [u8] {
    match self {
      | Kind::Dir => b"d",
      | Kind::File => b"f",
      | Kind::Link => b"l",
    }
  }
}

fn walk(root: &Path, rel: &Path, out: &mut Vec<(PathBuf, Kind, String)>) -> Res<()> {
  for entry in fs::read_dir(root.join(rel))? {
    let entry = entry?;
    let path = rel.join(entry.file_name());
    if rel.as_os_str().is_empty() && SEAL_FILES.iter().any(|seal| entry.file_name() == *seal) {
      continue;
    }
    let meta = fs::symlink_metadata(root.join(&path))?;
    let kind = if meta.file_type().is_symlink() {
      Kind::Link
    } else if meta.is_dir() {
      Kind::Dir
    } else if meta.is_file() {
      Kind::File
    } else {
      return Err(format!("{}: neither a file, a directory nor a symlink", path.display()).into());
    };
    let detail = match kind {
      | Kind::Link => hex(os_str_bytes(fs::read_link(root.join(&path))?.as_os_str())),
      | Kind::File => file_exec_flag(&meta).to_string(),
      | Kind::Dir => String::new(),
    };
    out.push((path.clone(), kind, detail));
    if kind == Kind::Dir {
      walk(root, &path, out)?;
    }
  }
  Ok(())
}

fn file_sha256(path: &Path) -> std::io::Result<String> {
  let mut file = File::open(path)?;
  let mut hasher = Sha256::new();
  let mut buffer = vec![0; 1 << 20];
  loop {
    let read = file.read(&mut buffer)?;
    if read == 0 {
      return Ok(hex(&hasher.finalize()));
    }
    hasher.update(&buffer[..read]);
  }
}

fn read_trimmed(path: &Path) -> Option<String> {
  fs::read_to_string(path).ok().map(|text| text.trim_end_matches('\n').to_string())
}

/// Facts about `<store>/<key>`, read lazily: the digest is computed only for a present tree whose
/// key matches, since it reads every file.
pub fn observe(dir: &Path, key: &str) -> Probe {
  let sealed_key = read_trimmed(&dir.join("KEY"));
  let sealed_digest = read_trimmed(&dir.join("DIGEST"));
  let present = sealed_key.is_some() && sealed_digest.is_some();
  let key_matches = present && sealed_key.as_deref() == Some(key);
  let digest_matches = key_matches
    && match tree_digest(dir, key) {
      | Ok(digest) => sealed_digest.as_deref() == Some(digest.as_str()),
      | Err(error) => {
        eprintln!("lean-layer1: {}: {error}", dir.display());
        false
      },
    };
  Probe { present, key_matches, digest_matches }
}

/// Takes write permission from a verified tree that still has it: a seal stopped between its last
/// two steps, or an older version made it. A read-only mount already protects the tree.
fn protect_verified(dir: &Path) {
  let writable = fs::symlink_metadata(dir).is_ok_and(|meta| !meta.permissions().readonly());
  if !writable {
    return;
  }
  match set_tree_writable(dir, false) {
    | Err(error) if error.kind() != std::io::ErrorKind::ReadOnlyFilesystem => {
      eprintln!("lean-layer1: {} stays writable: {error}", dir.display());
    },
    | _ => {},
  }
}

/// Probes `<store>/<key>` for `root`. The contents of the checkout and the store never change; a
/// verified tree that is still writable becomes read-only.
pub fn probe_store(root: &Path, store: &Path) -> StoreProbe {
  match key(root) {
    | Ok(computed_key) => {
      let dir = store.join(&computed_key);
      let decision = decide(observe(&dir, &computed_key));
      if decision == Decision::Use {
        protect_verified(&dir);
      }
      StoreProbe { key: Some(computed_key), dir, decision, key_error: None }
    },
    | Err(error) => StoreProbe {
      key:       None,
      dir:       store.to_path_buf(),
      decision:  decide(Probe { present: false, key_matches: false, digest_matches: false }),
      key_error: Some(error.to_string()),
    },
  }
}

/// Brings the git index of every package up to date. Lake runs this same `git diff` when it loads a
/// workspace, and git writes the index back when the file times in it are old, as they are after a
/// copy. Without this step the first Lake run on a sealed tree would change it (#2295).
fn refresh_package_indexes(packages: &Path) -> Res<()> {
  for entry in fs::read_dir(packages)? {
    let package = entry?.path();
    if !package.join(".git").exists() {
      continue;
    }
    let output = Command::new("git")
      .args(["diff", "--exit-code", "--name-only", "HEAD"])
      .current_dir(&package)
      .env_remove("GIT_DIR")
      .env_remove("GIT_WORK_TREE")
      .env_remove("GIT_INDEX_FILE")
      .output()
      .map_err(|e| format!("git diff in {}: {e}", package.display()))?;
    if !output.status.success() {
      let (changes, error) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
      return Err(format!("{} differs from its commit: {}{}", package.display(), changes.trim(), error.trim()).into());
    }
  }
  Ok(())
}

/// Fails unless `path` itself is a directory. `Path::is_dir` accepts a link to one, of which the
/// digest covers only the path (#2402).
fn require_real_dir(path: &Path) -> Res<()> {
  let kind = fs::symlink_metadata(path).map_err(|e| format!("{}: {e}", path.display()))?.file_type();
  if kind.is_symlink() {
    return Err(format!("{} is a symbolic link, not a real directory", path.display()).into());
  }
  if !kind.is_dir() {
    return Err(format!("{} is not a directory", path.display()).into());
  }
  Ok(())
}

/// Seals `staging` into `<store>/<key>` with `DIGEST` and `KEY`, atomically renames it, and only
/// then takes write permission from the whole tree. The files of the packages lose it before the
/// index refresh, because git also reads the time of a permission change, which would make a fresh
/// index old again. A seal that fails before the rename leaves a staging tree that its owner can
/// delete; `probe_store` finishes one that stops after it.
pub fn seal(root: &Path, store: &Path, staging: &Path) -> Res<(String, String)> {
  let computed_key = key(root)?;
  let target = store.join(&computed_key);
  if target.exists() {
    return Err(format!("{} already exists; a sealed tree is never rewritten", target.display()).into());
  }
  for tree in ["aeneas", "packages", "toolchain"] {
    require_real_dir(&staging.join(tree))?;
  }
  if !staging.join("toolchain/bin").is_dir() {
    return Err(format!("{} lacks toolchain/bin", staging.display()).into());
  }
  let packages = staging.join("packages");
  protect_files(&packages)?;
  refresh_package_indexes(&packages)?;
  let digest = tree_digest(staging, &computed_key)?;
  fs::write(staging.join("DIGEST"), format!("{digest}\n"))?;
  fs::write(staging.join("KEY"), format!("{computed_key}\n"))?;
  fs::rename(staging, &target)?;
  set_tree_writable(&target, false).map_err(|e| format!("{}: {e}", target.display()))?;
  Ok((computed_key, digest))
}

fn push_if_dir(out: &mut Vec<PathBuf>, candidate: PathBuf) {
  if candidate.is_dir() && !out.contains(&candidate) {
    out.push(candidate);
  }
}

fn collect_lake_build_dirs(base: &Path, olean_dirs: &mut Vec<PathBuf>, lib_dirs: &mut Vec<PathBuf>) {
  let lib = base.join(".lake/build/lib");
  // Adding `lib` to `LEAN_PATH` lets its `lean` directory shadow the `Lean` module on
  // case-insensitive filesystems.
  push_if_dir(olean_dirs, lib.join("lean"));
  push_if_dir(lib_dirs, lib);
}

/// Collects deterministic `LEAN_PATH` and shared-library directories from a sealed Layer 1 tree.
pub fn collect_lean_paths(store_dir: &Path) -> Layer1Paths {
  let mut olean_dirs = Vec::new();
  let mut lib_dirs = Vec::new();

  collect_lake_build_dirs(&store_dir.join("aeneas/backends/lean"), &mut olean_dirs, &mut lib_dirs);

  let packages_dir = store_dir.join("packages");
  if let Ok(entries) = fs::read_dir(&packages_dir) {
    let mut pkg_dirs: Vec<PathBuf> = entries.flatten().map(|e| e.path()).filter(|p| p.is_dir()).collect();
    pkg_dirs.sort();
    for pkg in pkg_dirs {
      collect_lake_build_dirs(&pkg, &mut olean_dirs, &mut lib_dirs);
    }
  }

  let toolchain_dir = store_dir.join("toolchain");
  push_if_dir(&mut lib_dirs, toolchain_dir.join("lib/lean"));
  push_if_dir(&mut lib_dirs, toolchain_dir.join("lib"));

  let lean_bin = if cfg!(windows) {
    let exe = toolchain_dir.join("bin/lean.exe");
    if exe.is_file() {
      Some(exe)
    } else {
      let fallback = toolchain_dir.join("bin/lean");
      fallback.is_file().then_some(fallback)
    }
  } else {
    let lean_candidate = toolchain_dir.join("bin/lean");
    lean_candidate.is_file().then_some(lean_candidate)
  };

  Layer1Paths { olean_dirs, lib_dirs, lean_bin, toolchain_dir }
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn resolve_local_store_precedence() {
    let base = env::temp_dir();
    let explicit = base.join("custom/store");
    let env_store = base.join("env/store");
    let home = base.join("user-home");
    let home_with_slash = format!("{}/", home.display());
    assert_eq!(
      resolve_local_store(Some(&explicit), Some(env_store.as_os_str()), Some(home.as_os_str())).unwrap(),
      normalize_lexical(&explicit)
    );
    assert_eq!(
      resolve_local_store(None, Some(env_store.as_os_str()), Some(home.as_os_str())).unwrap(),
      normalize_lexical(&env_store)
    );
    assert_eq!(
      resolve_local_store(None, Some(OsStr::new("")), Some(OsStr::new(&home_with_slash))).unwrap(),
      normalize_lexical(&home.join(".cache/lean/layer1"))
    );
    assert!(resolve_local_store(None, None, None).is_err());
  }

  #[test]
  fn resolve_local_store_absolutizes_relative_paths() {
    let cwd = env::current_dir().unwrap();
    let explicit = resolve_local_store(Some(Path::new("./rel/store")), None, None).unwrap();
    assert!(explicit.is_absolute(), "expected absolute path, got {}", explicit.display());
    assert_eq!(explicit, normalize_lexical(&cwd.join("rel/store")));

    let from_env = resolve_local_store(None, Some(OsStr::new("nested/../env-store")), None).unwrap();
    assert!(from_env.is_absolute(), "expected absolute path, got {}", from_env.display());
    assert_eq!(from_env, normalize_lexical(&cwd.join("env-store")));
  }

  #[test]
  fn collect_lean_paths_orders_aeneas_then_sorted_packages() {
    let dir = std::env::temp_dir().join(format!("lean-layer1-lib-test-{}", std::process::id()));
    let _removed = fs::remove_dir_all(&dir);
    fs::create_dir_all(dir.join("aeneas/backends/lean/.lake/build/lib/lean")).unwrap();
    fs::create_dir_all(dir.join("packages/mathlib/.lake/build/lib/lean")).unwrap();
    fs::create_dir_all(dir.join("packages/aesop/.lake/build/lib/lean")).unwrap();
    fs::create_dir_all(dir.join("packages/native/.lake/build/lib")).unwrap();
    fs::create_dir_all(dir.join("toolchain/bin")).unwrap();
    fs::write(dir.join("toolchain/bin/lean"), "#!/bin/sh\n").unwrap();

    let paths = collect_lean_paths(&dir);
    assert_eq!(paths.lean_bin, Some(dir.join("toolchain/bin/lean")));
    assert_eq!(paths.olean_dirs, vec![
      dir.join("aeneas/backends/lean/.lake/build/lib/lean"),
      dir.join("packages/aesop/.lake/build/lib/lean"),
      dir.join("packages/mathlib/.lake/build/lib/lean"),
    ]);
    assert_eq!(paths.lib_dirs, vec![
      dir.join("aeneas/backends/lean/.lake/build/lib"),
      dir.join("packages/aesop/.lake/build/lib"),
      dir.join("packages/mathlib/.lake/build/lib"),
      dir.join("packages/native/.lake/build/lib"),
    ]);
    let _removed = fs::remove_dir_all(&dir);
  }
}
