// SPDX-License-Identifier: Apache-2.0
//! The commands one shard of ci.yml's `quint (mbt)` job runs (#1691). Every shard runs its part of
//! the kernel replays. Every other replay registered in `mbt-replays/` for job `quint` runs in the
//! shard that owns its package, by the target it names and with the features that target
//! requires, so a new registration needs no change here. Every mode fails before anything runs
//! when a file of `mbt-replays/` cannot be read or parsed, names an unknown job, misses a field,
//! names its target other than by one `package` or the kernel manifest, names a target `cargo
//! metadata` does not report, or names a package no shard owns and no other step replays.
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

use quint_mbt_shards_domain::{accepts, place, runs_on, Origin, Package, Placement, Registration, Target, SHARDS};
use serde_json::Value;

const KERNEL_STEP: &str = "quint-connect MBT";
const KERNEL_MANIFEST: &str = "tools/kernel-source-tests/Cargo.toml";
const KERNEL_TARGET: &str = "kernel_source_tests";
/// The steps of ci.yml's quint job that replay a target themselves, with its package and target.
const OTHER_STEPS: &[(&str, &str, &str)] = &[("Typed delivery MBT", "fraktor-testkit-typed", "reliable_delivery_spec")];
/// The jobs of `scripts/mbt_test_selection.py` that collect test lists (`COLLECTING_JOBS`).
const JOBS: &[&str] = &["check", "quint", "no-std-reentry", "kernel-no-std"];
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

/// The library targets of one package, and its integration test targets with their
/// `required-features`.
#[derive(Default)]
struct Targets {
  libs:  BTreeSet<String>,
  tests: BTreeMap<String, Vec<String>>,
}

/// One command a shard runs besides the kernel one: its step, package and target kind, the
/// targets it names and the features they require.
#[derive(Default)]
struct Suite {
  targets:  BTreeSet<String>,
  features: BTreeSet<String>,
}

/// One registration of job `quint`, as `mbt-replays/<id>.json` states it.
struct Replay {
  id:      String,
  step:    String,
  package: Option<String>,
  target:  String,
  origin:  Origin,
  /// Why the registration cannot run as written, when `origin` is `Malformed`.
  problem: String,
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
  let mut groups: BTreeMap<(String, String, bool), Suite> = BTreeMap::new();
  let mut rejected = Vec::new();
  for replay in &replays {
    let package = replay.package.as_deref();
    let kind = package.map_or(Target::Absent, |name| target_kind(&targets, name, &replay.target));
    let unit = package.and_then(|name| UNITS.iter().find(|(owned, _)| *owned == name).map(|(_, unit)| *unit));
    let placement = place(Registration { origin: replay.origin, unit, target: kind });
    if placement == Placement::Malformed {
      rejected.push(format!("{}: {}", replay.id, replay.problem));
    } else if placement == Placement::Unowned {
      rejected.push(format!(
        "{}: no shard owns package `{}` and no other step of ci.yml replays its target `{}` under step `{}`",
        replay.id,
        package.unwrap_or(""),
        replay.target,
        replay.step
      ));
    } else if placement == Placement::Missing {
      rejected.push(format!(
        "{}: cargo metadata reports no target `{}` in package `{}`",
        replay.id,
        replay.target,
        package.unwrap_or("")
      ));
    } else if runs_on(placement, shard) && placement != Placement::KernelPool {
      let key = (replay.step.clone(), package.unwrap_or("").to_string(), matches!(placement, Placement::Lib(_)));
      let suite = groups.entry(key).or_default();
      suite.targets.insert(replay.target.clone());
      if let Some(features) = targets.get(package.unwrap_or("")).and_then(|found| found.tests.get(&replay.target)) {
        suite.features.extend(features.iter().cloned());
      }
    }
  }
  if !rejected.is_empty() {
    return Err(format!("registrations that cannot run: {}", rejected.join("; ")));
  }
  let mut commands = vec![kernel_command(shard)];
  for ((step, package, lib), suite) in groups {
    commands.push(suite_command(&step, &package, lib, &suite));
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

fn suite_command(step: &str, package: &str, lib: bool, suite: &Suite) -> Vec<String> {
  let mut command = selection_head("run");
  command.extend(["--step", step, "--", "cargo", "test", "-p", package].iter().map(|s| s.to_string()));
  if !suite.features.is_empty() {
    command.extend(["--features".to_string(), suite.features.iter().cloned().collect::<Vec<_>>().join(",")]);
  }
  if lib {
    command.extend(["--lib", "_mbt_test::"].iter().map(|s| s.to_string()));
  } else {
    for target in &suite.targets {
      command.extend(["--test".to_string(), target.clone()]);
    }
  }
  command.extend(["--", "--ignored"].iter().map(|s| s.to_string()));
  command
}

/// The registrations of job `quint` under `directory`, in file name order. A file that cannot be
/// read, parsed or recognised fails the whole read, so no registration is skipped silently.
fn registrations(directory: &Path) -> Result<Vec<Replay>, String> {
  let mut names = Vec::new();
  for entry in fs::read_dir(directory).map_err(|err| format!("cannot read {}: {err}", directory.display()))? {
    let entry = entry.map_err(|err| format!("cannot read {}: {err}", directory.display()))?;
    let name = entry.file_name().into_string().map_err(|name| format!("non-UTF-8 file name {name:?}"))?;
    if name.ends_with(".json") {
      names.push(name);
    }
  }
  names.sort();
  let mut replays = Vec::new();
  for name in names {
    let path = directory.join(&name);
    let text = fs::read_to_string(&path).map_err(|err| format!("cannot read {}: {err}", path.display()))?;
    let row: Value = serde_json::from_str(&text).map_err(|err| format!("cannot parse {}: {err}", path.display()))?;
    let id = name.strip_suffix(".json").unwrap_or(&name).to_string();
    if let Some(replay) = replay_of(id, &row) {
      replays.push(replay);
    }
  }
  Ok(replays)
}

/// The registration of job `quint` that `row` states, `None` for another known job, and a
/// `Malformed` one for anything this command cannot run as written.
fn replay_of(id: String, row: &Value) -> Option<Replay> {
  let text = |key: &str| row.get(key).and_then(Value::as_str).map(str::to_string);
  let malformed = |problem: String| {
    Some(Replay {
      id: id.clone(),
      step: String::new(),
      package: None,
      target: String::new(),
      origin: Origin::Malformed,
      problem,
    })
  };
  if !row.is_object() {
    return malformed("is not a JSON object".to_string());
  }
  match text("job") {
    | Some(job) if job == "quint" => {},
    | Some(job) if JOBS.contains(&job.as_str()) => return None,
    | Some(job) => return malformed(format!("names job `{job}`, which is not one of {}", JOBS.join(", "))),
    | None => return malformed("has no string `job`".to_string()),
  }
  let (Some(step), Some(target), Some(_)) = (text("step"), text("target"), text("test")) else {
    return malformed("has no string `step`, `target` or `test`".to_string());
  };
  let package = text("package");
  let origin = match (package.as_deref(), row.get("manifest")) {
    | (Some(name), None) if OTHER_STEPS.contains(&(step.as_str(), name, target.as_str())) => Origin::OtherStep,
    | (Some(_), None) => Origin::Package,
    | (None, Some(manifest))
      if manifest.as_str() == Some(KERNEL_MANIFEST) && target == KERNEL_TARGET && step == KERNEL_STEP =>
    {
      Origin::Kernel
    },
    | (None, Some(_)) => {
      return malformed(format!(
        "names a manifest other than `{KERNEL_MANIFEST}` with target `{KERNEL_TARGET}` and step `{KERNEL_STEP}`"
      ))
    },
    | _ => return malformed("must name exactly one of a string `package` and `manifest`".to_string()),
  };
  Some(Replay { id, step, package, target, origin, problem: String::new() })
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
        let features =
          target["required-features"].as_array().into_iter().flatten().filter_map(Value::as_str).map(str::to_string);
        entry.tests.insert(name, features.collect());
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
    | Some(found) if found.tests.contains_key(name) => Target::Test,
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
