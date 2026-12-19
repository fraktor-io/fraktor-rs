// SPDX-License-Identifier: Apache-2.0
//! `lean-layer1 key|probe|seal|threads`: the file and process side of `lean-layer1-domain`.
//!
//! - `key` prints the Layer 1 key of the checkout in the current directory.
//! - `probe --store <dir> --github-output <file> --github-path <file>` decides whether the job uses
//!   `<store>/<key>`, links it into `tools/lean` when it does, and records `hit` and `reason`.
//! - `seal --store <dir> --staging <dir>` is the host writer's last step: it records the key and
//!   the digest in the staging tree and renames it to `<store>/<key>`.
//! - `threads --github-env <file> [--cpu-max <file>]` sets `LEAN_NUM_THREADS` from the cgroup
//!   quota.
use std::{
  env,
  error::Error,
  fs::{self, File, OpenOptions},
  io::{Read, Write},
  os::unix::{ffi::OsStrExt, fs::PermissionsExt},
  path::{Path, PathBuf},
  sync::{
    atomic::{AtomicUsize, Ordering},
    Mutex,
  },
  thread,
};

use lean_layer1_domain::{decide, lean_threads, Decision, Probe, Quota};
use sha2::{Digest, Sha256};

type Res<T> = Result<T, Box<dyn Error>>;

const WORKFLOW: &str = ".github/workflows/lean-verify.yml";
const LEAN_DIR: &str = "tools/lean";
/// The workflow-level pins that select the Aeneas release, in the order they enter the key.
const PINS: [&str; 3] = ["AENEAS_RELEASE_TAG", "AENEAS_SHA256", "AENEAS_LEAN_BUILD_SHA256"];
/// Files the writer adds to a sealed tree; the digest covers everything else.
const SEAL_FILES: [&str; 2] = ["KEY", "DIGEST"];

fn main() {
  if let Err(error) = run(&env::args().skip(1).collect::<Vec<_>>()) {
    eprintln!("lean-layer1: {error}");
    std::process::exit(2);
  }
}

fn run(args: &[String]) -> Res<()> {
  let (command, rest) = args.split_first().ok_or("usage: lean-layer1 key|probe|seal|threads [options]")?;
  let opt = |name: &str| -> Option<PathBuf> {
    rest.iter().position(|a| a == name).and_then(|i| rest.get(i + 1)).map(PathBuf::from)
  };
  let need = |name: &str| opt(name).ok_or_else(|| format!("{command} needs {name} <path>"));
  match command.as_str() {
    | "key" => {
      println!("{}", key(Path::new("."))?);
      Ok(())
    },
    | "probe" => probe(&need("--store")?, &need("--github-output")?, &need("--github-path")?),
    | "seal" => seal(&need("--store")?, &need("--staging")?),
    | "threads" => {
      threads(&opt("--cpu-max").unwrap_or_else(|| "/sys/fs/cgroup/cpu.max".into()), &need("--github-env")?)
    },
    | other => Err(format!("unknown command {other}").into()),
  }
}

/// The value of a top-level `env:` pin of the Lean workflow, for this machine's architecture.
fn pin(workflow: &str, name: &str) -> Res<String> {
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
fn key(root: &Path) -> Res<String> {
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
fn tree_digest(dir: &Path, key: &str) -> Res<String> {
  let mut entries = Vec::new();
  walk(dir, Path::new(""), &mut entries)?;
  entries.sort_by(|a, b| a.0.as_os_str().as_bytes().cmp(b.0.as_os_str().as_bytes()));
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
    all.update(path.as_os_str().as_bytes());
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
      | Kind::Link => hex(fs::read_link(root.join(&path))?.as_os_str().as_bytes()),
      | Kind::File => if meta.permissions().mode() & 0o111 != 0 { "x" } else { "-" }.to_string(),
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

fn append(path: &Path, text: &str) -> Res<()> {
  OpenOptions::new().append(true).create(true).open(path)?.write_all(text.as_bytes())?;
  Ok(())
}

fn read_trimmed(path: &Path) -> Option<String> {
  fs::read_to_string(path).ok().map(|text| text.trim_end_matches('\n').to_string())
}

/// Facts about `<store>/<key>`, read lazily: the digest is computed only for a present tree whose
/// key matches, since it reads every file.
fn observe(dir: &Path, key: &str) -> Probe {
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

/// Fails the step only when the runner's own files (`GITHUB_OUTPUT`, `GITHUB_PATH`, the links in
/// `tools/lean`) cannot be written; a key the checkout cannot yield falls back like an absent tree.
fn probe(store: &Path, github_output: &Path, github_path: &Path) -> Res<()> {
  let (dir, decision) = match key(Path::new(".")) {
    | Ok(key) => {
      let dir = store.join(&key);
      let decision = decide(observe(&dir, &key));
      (dir, decision)
    },
    | Err(error) => {
      println!("::warning::Lean Layer 1: no key from this checkout ({error}); using the cache path");
      (store.to_path_buf(), decide(Probe { present: false, key_matches: false, digest_matches: false }))
    },
  };
  if decision == Decision::Use {
    link(&dir)?;
    append(github_path, &format!("{}\n", dir.join("toolchain/bin").display()))?;
  }
  println!("::notice::Lean Layer 1 from the runner host: {} ({})", decision.code(), dir.display());
  append(github_output, &format!("hit={}\nreason={}\n", decision == Decision::Use, decision.code()))
}

/// Points the checkout's dependency directories at the verified host tree.
fn link(dir: &Path) -> Res<()> {
  let lean = Path::new(LEAN_DIR);
  fs::create_dir_all(lean.join(".lake"))?;
  std::os::unix::fs::symlink(dir.join("aeneas"), lean.join(".aeneas"))?;
  std::os::unix::fs::symlink(dir.join("packages"), lean.join(".lake/packages"))?;
  Ok(())
}

fn seal(store: &Path, staging: &Path) -> Res<()> {
  let key = key(Path::new("."))?;
  let target = store.join(&key);
  if target.exists() {
    return Err(format!("{} already exists; a sealed tree is never rewritten", target.display()).into());
  }
  for tree in ["aeneas", "packages", "toolchain/bin"] {
    if !staging.join(tree).is_dir() {
      return Err(format!("{} lacks {tree}", staging.display()).into());
    }
  }
  let digest = tree_digest(staging, &key)?;
  fs::write(staging.join("DIGEST"), format!("{digest}\n"))?;
  fs::write(staging.join("KEY"), format!("{key}\n"))?;
  fs::rename(staging, &target)?;
  println!("{key} {digest}");
  Ok(())
}

/// Parses `cpu.max`; a missing file (cgroup v1, macOS) means no quota to follow.
fn quota(cpu_max: &Path) -> Res<Quota> {
  let Ok(text) = fs::read_to_string(cpu_max) else { return Ok(Quota::Unlimited) };
  let mut fields = text.split_whitespace();
  match (fields.next(), fields.next().map(str::parse::<u64>), fields.next()) {
    | (Some("max"), Some(Ok(_)), None) => Ok(Quota::Unlimited),
    | (Some(quota), Some(Ok(period)), None) => Ok(Quota::Limited { quota: quota.parse()?, period }),
    | _ => Err(format!("{}: unexpected contents {text:?}", cpu_max.display()).into()),
  }
}

/// An unreadable quota leaves Lean's default rather than failing the job.
fn threads(cpu_max: &Path, github_env: &Path) -> Res<()> {
  let quota = quota(cpu_max).unwrap_or_else(|error| {
    println!("::warning::{error}; LEAN_NUM_THREADS stays unset");
    Quota::Unlimited
  });
  match lean_threads(quota) {
    | Some(n) => {
      println!("::notice::LEAN_NUM_THREADS={n} from the CPU quota in {}", cpu_max.display());
      append(github_env, &format!("LEAN_NUM_THREADS={n}\n"))
    },
    | None => {
      println!("::notice::No CPU quota in {}; LEAN_NUM_THREADS stays unset", cpu_max.display());
      Ok(())
    },
  }
}
