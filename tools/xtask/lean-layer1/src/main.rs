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
  fs::{self, OpenOptions},
  io::Write,
  path::{Path, PathBuf},
};

use lean_layer1::{key, lean_threads, probe_store, seal, Decision, Quota, Res, LEAN_DIR};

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
    | "seal" => {
      let (computed_key, digest) = seal(Path::new("."), &need("--store")?, &need("--staging")?)?;
      println!("{computed_key} {digest}");
      Ok(())
    },
    | "threads" => {
      threads(&opt("--cpu-max").unwrap_or_else(|| "/sys/fs/cgroup/cpu.max".into()), &need("--github-env")?)
    },
    | other => Err(format!("unknown command {other}").into()),
  }
}

fn append(path: &Path, text: &str) -> Res<()> {
  OpenOptions::new().append(true).create(true).open(path)?.write_all(text.as_bytes())?;
  Ok(())
}

/// Fails the step only when the runner's own files (`GITHUB_OUTPUT`, `GITHUB_PATH`, the links in
/// `tools/lean`) cannot be written; a key the checkout cannot yield falls back like an absent tree.
fn probe(store: &Path, github_output: &Path, github_path: &Path) -> Res<()> {
  let result = probe_store(Path::new("."), store);
  if let Some(error) = result.key_error {
    println!("::warning::Lean Layer 1: no key from this checkout ({error}); using the cache path");
  }
  if result.decision == Decision::Use {
    link(&result.dir)?;
    append(github_path, &format!("{}\n", result.dir.join("toolchain/bin").display()))?;
  }
  println!("::notice::Lean Layer 1 from the runner host: {} ({})", result.decision.code(), result.dir.display());
  append(github_output, &format!("hit={}\nreason={}\n", result.decision == Decision::Use, result.decision.code()))
}

/// Points the checkout's dependency directories at the verified host tree.
fn link(dir: &Path) -> Res<()> {
  let lean = Path::new(LEAN_DIR);
  fs::create_dir_all(lean.join(".lake"))?;
  std::os::unix::fs::symlink(dir.join("aeneas"), lean.join(".aeneas"))?;
  std::os::unix::fs::symlink(dir.join("packages"), lean.join(".lake/packages"))?;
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
