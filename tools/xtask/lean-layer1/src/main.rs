// SPDX-License-Identifier: Apache-2.0
//! `lean-layer1 threads`: the file and process side of `lean-layer1-domain`.
//!
//! - `threads --github-env <file> [--cpu-max <file>]` sets `LEAN_NUM_THREADS` from the cgroup
//!   quota.
use std::{
  env,
  error::Error,
  fs::{self, OpenOptions},
  io::Write,
  path::{Path, PathBuf},
};

use lean_layer1_domain::{lean_threads, Quota};

type Res<T> = Result<T, Box<dyn Error>>;

fn main() {
  if let Err(error) = run(&env::args().skip(1).collect::<Vec<_>>()) {
    eprintln!("lean-layer1: {error}");
    std::process::exit(2);
  }
}

fn run(args: &[String]) -> Res<()> {
  let (command, rest) = args.split_first().ok_or("usage: lean-layer1 threads [options]")?;
  let opt = |name: &str| -> Option<PathBuf> {
    rest.iter().position(|a| a == name).and_then(|i| rest.get(i + 1)).map(PathBuf::from)
  };
  let need = |name: &str| opt(name).ok_or_else(|| format!("{command} needs {name} <path>"));
  match command.as_str() {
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
