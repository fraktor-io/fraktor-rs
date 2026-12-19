// SPDX-License-Identifier: Apache-2.0
//! The commands one shard of ci.yml's `quint (mbt)` job runs (#1691). Every shard runs its part of
//! the kernel replays. Every other replay registered in `mbt-replays/` for job `quint` runs in the
//! shard that owns its package, by the target it names, so a new registration needs no change
//! here. A registration whose target `cargo metadata` does not know fails the run.
//!
//! Usage, from the repository root with `QUINT_SHARD` and `QUINT_SHARDS` set:
//! `quint-mbt-shards plan | run | check-selection`. `plan` prints the commands, `run` runs them in
//! order and stops at the first failure with its status, and `check-selection` checks that the
//! shard selected every replay it owns. Exits 1 on an unreadable input and 2 on a usage error.

use std::{
  collections::{BTreeMap, BTreeSet},
  env, fs,
  path::Path,
  process::{Command, ExitCode},
  time::Instant,
};

use quint_mbt_shards_domain::{accepts, place, runs_on, Package, Placement, Registration, Target, SHARDS};
use serde_json::Value;

const KERNEL_STEP: &str = "quint-connect MBT";
const KERNEL_CARGO: &[&str] = &[
  "cargo",
  "test",
  "--locked",
  "--manifest-path",
  "tools/kernel-source-tests/Cargo.toml",
  "--lib",
  "--no-default-features",
  "--features",
  "test-support,blocking-api",
  "_mbt_test::",
  "--",
  "--ignored",
];
const UNITS: &[(&str, Package)] = &[("fraktor-actor", Package::Actor), ("fraktor-testkit", Package::Testkit)];
const USAGE: &str = "quint-mbt-shards: usage: quint-mbt-shards plan | run | check-selection";

/// The library and integration test targets of one package.
#[derive(Default)]
struct Targets {
  libs:  BTreeSet<String>,
  tests: BTreeSet<String>,
}

/// One registration of job `quint`, as `mbt-replays/<id>.json` states it.
struct Replay {
  id:      String,
  step:    String,
  package: Option<String>,
  target:  String,
}

fn main() -> ExitCode {
  let args: Vec<String> = env::args().skip(1).collect();
  let [mode] = args.as_slice() else {
    eprintln!("{USAGE}");
    return ExitCode::from(2);
  };
  if !matches!(mode.as_str(), "plan" | "run" | "check-selection") {
    eprintln!("{USAGE}");
    return ExitCode::from(2);
  }
  let shard = match shard_from_env() {
    | Ok(shard) => shard,
    | Err(reason) => {
      eprintln!("{reason}");
      return ExitCode::from(1);
    },
  };
  let commands = match commands_of(shard) {
    | Ok(commands) => commands,
    | Err(reason) => {
      eprintln!("quint-mbt-shards: {reason}");
      return ExitCode::from(1);
    },
  };
  match mode.as_str() {
    | "plan" => {
      for command in &commands {
        println!("{}", command.join(" "));
      }
      ExitCode::SUCCESS
    },
    | "run" => run_all(&commands),
    | _ => ExitCode::from(exit_byte(python(&check_selection_of(shard)))),
  }
}

/// The shard `QUINT_SHARD` names, when `QUINT_SHARDS` is the shard count and both are written as
/// `scripts/ci_quint_parts.py` writes them.
fn shard_from_env() -> Result<u32, String> {
  let shard = env::var("QUINT_SHARD").unwrap_or_default();
  let shards = env::var("QUINT_SHARDS").unwrap_or_default();
  match (canonical(&shard), canonical(&shards)) {
    | (Some(k), Some(n)) if accepts(k, n) => Ok(k),
    | _ => {
      Err(format!("QUINT_SHARD and QUINT_SHARDS must name one of the {SHARDS} shards (got '{shard}' and '{shards}')"))
    },
  }
}

fn canonical(text: &str) -> Option<u32> {
  text.parse::<u32>().ok().filter(|value| value.to_string() == text)
}

fn unit_owners() -> Vec<String> {
  UNITS.iter().map(|(name, unit)| format!("{name}={}", quint_mbt_shards_domain::owner(*unit))).collect()
}

fn selection_head(subcommand: &str) -> Vec<String> {
  ["scripts/mbt_test_selection.py", "--job", "quint", subcommand].iter().map(|s| s.to_string()).collect()
}

fn check_selection_of(shard: u32) -> Vec<String> {
  let mut command = selection_head("check");
  command.extend(["--shard".to_string(), format!("{shard}/{SHARDS}")]);
  for owner in unit_owners() {
    command.extend(["--unit-owner".to_string(), owner]);
  }
  command
}

/// The kernel command of the shard, then one command per step, package and target kind that the
/// shard owns, in that order.
fn commands_of(shard: u32) -> Result<Vec<Vec<String>>, String> {
  let replays = registrations(Path::new("mbt-replays"))?;
  let targets = workspace_targets()?;
  let mut groups: BTreeMap<(String, String, bool), BTreeSet<String>> = BTreeMap::new();
  let mut missing = Vec::new();
  for replay in &replays {
    let package = replay.package.as_deref();
    let kind = package.map_or(Target::Absent, |name| target_kind(&targets, name, &replay.target));
    let unit = package.and_then(|name| UNITS.iter().find(|(owned, _)| *owned == name).map(|(_, unit)| *unit));
    let placement = place(Registration { by_manifest: package.is_none(), unit, target: kind });
    if placement == Placement::Missing {
      missing.push(format!("{} names target `{}` of package `{}`", replay.id, replay.target, package.unwrap_or("")));
    } else if runs_on(placement, shard) && placement != Placement::KernelPool {
      let key = (replay.step.clone(), package.unwrap_or("").to_string(), matches!(placement, Placement::Lib(_)));
      groups.entry(key).or_default().insert(replay.target.clone());
    }
  }
  if !missing.is_empty() {
    return Err(format!("registered MBT targets that cargo metadata does not know: {}", missing.join("; ")));
  }
  let mut commands = vec![kernel_command(shard)];
  for ((step, package, lib), names) in groups {
    commands.push(suite_command(&step, &package, lib, &names));
  }
  Ok(commands)
}

fn kernel_command(shard: u32) -> Vec<String> {
  let mut command = selection_head("run");
  command.extend(["--step", KERNEL_STEP, "--shard"].iter().map(|s| s.to_string()));
  command.push(format!("{shard}/{SHARDS}"));
  for owner in unit_owners() {
    command.extend(["--unit-owner".to_string(), owner]);
  }
  command.push("--".to_string());
  command.extend(KERNEL_CARGO.iter().map(|s| s.to_string()));
  command
}

fn suite_command(step: &str, package: &str, lib: bool, targets: &BTreeSet<String>) -> Vec<String> {
  let mut command = selection_head("run");
  command.extend(["--step", step, "--", "cargo", "test", "-p", package].iter().map(|s| s.to_string()));
  if lib {
    command.extend(["--lib", "_mbt_test::"].iter().map(|s| s.to_string()));
  } else {
    for target in targets {
      command.extend(["--test".to_string(), target.clone()]);
    }
  }
  command.extend(["--", "--ignored"].iter().map(|s| s.to_string()));
  command
}

/// The registrations of job `quint` under `directory`, in file name order.
fn registrations(directory: &Path) -> Result<Vec<Replay>, String> {
  let mut names: Vec<String> = fs::read_dir(directory)
    .map_err(|err| format!("cannot read {}: {err}", directory.display()))?
    .filter_map(|entry| entry.ok().map(|entry| entry.file_name().to_string_lossy().into_owned()))
    .filter(|name| name.ends_with(".json"))
    .collect();
  names.sort();
  let mut replays = Vec::new();
  for name in names {
    let path = directory.join(&name);
    let text = fs::read_to_string(&path).map_err(|err| format!("cannot read {}: {err}", path.display()))?;
    let row: Value = serde_json::from_str(&text).map_err(|err| format!("cannot parse {}: {err}", path.display()))?;
    if row["job"].as_str() != Some("quint") {
      continue;
    }
    let field = |key: &str| row[key].as_str().map(str::to_string);
    let (Some(step), Some(target)) = (field("step"), field("target")) else {
      return Err(format!("{} has no `step` or `target`", path.display()));
    };
    let id = name.trim_end_matches(".json").to_string();
    replays.push(Replay { id, step, package: field("package"), target });
  }
  Ok(replays)
}

/// Each workspace package with the names of its library and integration test targets.
fn workspace_targets() -> Result<BTreeMap<String, Targets>, String> {
  let output = Command::new("cargo")
    .args(["metadata", "--no-deps", "--format-version", "1"])
    .output()
    .map_err(|err| format!("cannot run cargo metadata: {err}"))?;
  if !output.status.success() {
    return Err(format!("cargo metadata failed: {}", String::from_utf8_lossy(&output.stderr).trim()));
  }
  let metadata: Value =
    serde_json::from_slice(&output.stdout).map_err(|err| format!("cannot parse cargo metadata: {err}"))?;
  let mut packages = BTreeMap::new();
  for package in metadata["packages"].as_array().into_iter().flatten() {
    let entry: &mut Targets = packages.entry(package["name"].as_str().unwrap_or_default().to_string()).or_default();
    for target in package["targets"].as_array().into_iter().flatten() {
      let name = target["name"].as_str().unwrap_or_default().to_string();
      let kinds: Vec<&str> = target["kind"].as_array().into_iter().flatten().filter_map(Value::as_str).collect();
      if kinds.contains(&"test") {
        entry.tests.insert(name);
      } else if kinds.iter().any(|kind| kind.ends_with("lib") || *kind == "proc-macro") {
        entry.libs.insert(name);
      }
    }
  }
  Ok(packages)
}

fn target_kind(targets: &BTreeMap<String, Targets>, package: &str, name: &str) -> Target {
  match targets.get(package) {
    | Some(found) if found.libs.contains(name) => Target::Lib,
    | Some(found) if found.tests.contains(name) => Target::Test,
    | _ => Target::Absent,
  }
}

fn run_all(commands: &[Vec<String>]) -> ExitCode {
  for command in commands {
    let line = command.join(" ");
    println!("::group::{line}");
    let started = Instant::now();
    let status = python(command);
    println!("{line} took {:.0}s", started.elapsed().as_secs_f64());
    println!("::endgroup::");
    if status != 0 {
      return ExitCode::from(exit_byte(status));
    }
  }
  ExitCode::SUCCESS
}

/// The exit status of `python3 <command>`, 1 when it cannot start or ends on a signal.
fn python(command: &[String]) -> i32 {
  match Command::new("python3").args(command).status() {
    | Ok(status) => status.code().unwrap_or(1),
    | Err(err) => {
      eprintln!("quint-mbt-shards: cannot run python3: {err}");
      1
    },
  }
}

fn exit_byte(status: i32) -> u8 {
  u8::try_from(status).unwrap_or(1)
}
