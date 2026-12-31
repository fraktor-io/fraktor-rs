// SPDX-License-Identifier: Apache-2.0
//! `xtask tool-replays --shard K/N`: the part of the root package of `tools/xtask` that one shard
//! of `check-tools` tests.
//!
//! `cargo test --manifest-path tools/xtask/Cargo.toml` runs every target of that package one after
//! another, and Cargo cannot run a share of them. Here each target is a part of its own, and
//! `matrix_plan` gives it to a shard. The parts come from Cargo, so a new test needs no
//! registration. The command writes the parts that it ran to the output `parts` of its step, and
//! the receipt of the shard compares them with the plan of the run.
//!
//! `--check-selection` checks that the shard selected the registered replays that the plan gives
//! it.
use std::{
  collections::BTreeMap,
  env,
  fs::OpenOptions,
  io::Write,
  path::Path,
  process::{Command, ExitCode, ExitStatus},
};

use serde::Deserialize;
use serde_json::json;

use crate::matrix_plan::{parse_shard, tool_owners};

#[cfg(test)]
#[path = "tool_replays_test.rs"]
mod tests;

const MANIFEST: &str = "tools/xtask/Cargo.toml";
const STEP: &str = "Workflow replays";
const SELECTION: &str = "scripts/mbt_test_selection.py";

/// The line of the workflow that starts this command.
pub(crate) const CI_LINE: &str = r#"PATH="$PWD/node_modules/.bin:$PATH" cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- tool-replays --shard "${{ matrix.shard }}/${{ needs.matrix-plan.outputs.check-tools-shard-count }}""#;

/// What the shards of a whole matrix run together with `CI_LINE`, and what `scripts/check_pr.sh`
/// runs at once.
pub(crate) const WHOLE_LINE: &str = r#"PATH="$PWD/node_modules/.bin:$PATH" python3 scripts/mbt_test_selection.py --job check run --step "Workflow replays" -- cargo test --locked --manifest-path tools/xtask/Cargo.toml"#;

/// The part with the unit tests, and the one with the doctests, which Cargo runs only alone.
const UNITS: &str = "--lib --bins";
const DOCTESTS: &str = "--doc";

/// The step of `check-tools` that runs the registered replays of a manifest, or of one of its
/// targets. The shard of the step checks them. `mbt_test_selection.py` gives any other replay to
/// shard 1, so one that no step runs fails there.
pub(crate) const REPLAY_OWNERS: [(&str, &str); 5] = [
  ("tools/xtask/draft-ready/Cargo.toml", "Draft"),
  ("tools/xtask/xtask/Cargo.toml", "Crates"),
  ("tools/xtask/xtask/Cargo.toml#pr_readiness", "Readiness"),
  ("tools/quint-shards-domain/Cargo.toml", "Shards"),
  ("tools/syn-check/Cargo.toml", "SynTests"),
];

#[derive(Deserialize)]
struct Metadata {
  packages: Vec<Package>,
}

#[derive(Deserialize)]
struct Package {
  name:    String,
  targets: Vec<Target>,
}

#[derive(Deserialize)]
struct Target {
  name:              String,
  kind:              Vec<String>,
  test:              bool,
  #[serde(rename = "required-features", default)]
  required_features: Vec<String>,
}

/// Every part of the root package, named by the arguments that select it in `cargo test`. Together
/// they are what `cargo test` runs without a selection.
pub(crate) fn parts(root: &Path) -> Result<Vec<String>, String> {
  let mut command = Command::new("cargo");
  command.args(["metadata", "--locked", "--no-deps", "--format-version", "1", "--manifest-path", MANIFEST]);
  let ran = command.current_dir(root).output().map_err(|error| format!("cargo metadata: {error}"))?;
  if !ran.status.success() {
    return Err(format!("cargo metadata exited {}: {}", ran.status, String::from_utf8_lossy(&ran.stderr)));
  }
  let metadata: Metadata = serde_json::from_slice(&ran.stdout).map_err(|error| format!("cargo metadata: {error}"))?;
  let package = metadata.packages.into_iter().find(|package| package.name == "workflow-verify");
  let package = package.ok_or_else(|| format!("{MANIFEST} has no package workflow-verify"))?;
  let is_test = |target: &Target| target.kind == ["test"] && target.test && target.required_features.is_empty();
  let tests = package.targets.iter().filter(|target| is_test(target)).map(|target| format!("--test {}", target.name));
  Ok([UNITS, DOCTESTS].into_iter().map(str::to_owned).chain(tests).collect())
}

pub fn execute(args: &[String]) -> ExitCode {
  let done = match args.iter().map(String::as_str).collect::<Vec<_>>().as_slice() {
    | ["--shard", shard] => run(shard),
    | ["--shard", shard, "--check-selection"] => check_selection(shard),
    | _ => Err("usage: xtask tool-replays --shard <K/N> [--check-selection]".to_owned()),
  };
  done.unwrap_or_else(|message| {
    eprintln!("::error::tool-replays: {message}");
    ExitCode::FAILURE
  })
}

fn run(label: &str) -> Result<ExitCode, String> {
  let root = env::current_dir().map_err(|error| format!("read the current directory: {error}"))?;
  let (shard, size) = parse_shard(label)?;
  let owners = tool_owners(&root, size)?;
  let own: Vec<_> = parts(&root)?.into_iter().filter(|part| owners.get(part) == Some(&shard)).collect();
  println!("shard {label} runs {} parts of {MANIFEST}: {}", own.len(), own.join(" "));
  for mut command in commands(&own) {
    let status = status(&mut command)?;
    if !status.success() {
      return Ok(exit_code(status));
    }
  }
  if let Some(output) = env::var_os("GITHUB_OUTPUT") {
    let file = OpenOptions::new().append(true).create(true).open(output);
    let written = file.and_then(|mut file| writeln!(file, "parts={}", json!(own)));
    written.map_err(|error| format!("write the output of the step: {error}"))?;
  }
  Ok(ExitCode::SUCCESS)
}

/// The commands that run `parts`. The first one records its tests for `--check-selection`.
fn commands(parts: &[String]) -> Vec<Command> {
  let (doctests, targets): (Vec<_>, Vec<_>) = parts.iter().map(String::as_str).partition(|part| *part == DOCTESTS);
  let test = ["cargo", "test", "--locked", "--manifest-path", MANIFEST];
  let mut commands = Vec::new();
  if !targets.is_empty() {
    let mut command = Command::new("python3");
    command.args([SELECTION, "--job", "check", "run", "--step", STEP, "--"]).args(test);
    command.args(targets.iter().flat_map(|part| part.split(' ')));
    commands.push(command);
  }
  if !doctests.is_empty() {
    let mut command = Command::new(test[0]);
    command.args(&test[1..]).arg(DOCTESTS);
    commands.push(command);
  }
  commands
}

fn check_selection(label: &str) -> Result<ExitCode, String> {
  let (_, size) = parse_shard(label)?;
  let mut command = Command::new("python3");
  command.args([SELECTION, "--job", "check", "check", "--scope", "tools", "--shard", label]);
  for (unit, shard) in unit_owners(&tool_owners(Path::new("."), size)?) {
    command.arg("--unit-owner").arg(format!("{unit}={shard}"));
  }
  Ok(exit_code(status(&mut command)?))
}

/// The shard that checks the registered replays of each manifest or target.
fn unit_owners(owners: &BTreeMap<String, u32>) -> Vec<(String, u32)> {
  let steps = REPLAY_OWNERS.iter().map(|(unit, step)| ((*unit).to_owned(), owners[*step]));
  let target = |(part, shard): (&String, &u32)| {
    part.strip_prefix("--test ").map(|target| (format!("{MANIFEST}#{target}"), *shard))
  };
  steps.chain(owners.iter().filter_map(target)).collect()
}

fn status(command: &mut Command) -> Result<ExitStatus, String> {
  command.status().map_err(|error| format!("start {}: {error}", command.get_program().to_string_lossy()))
}

/// A command that a signal ended has no code and counts as failed.
fn exit_code(status: ExitStatus) -> ExitCode {
  if status.success() {
    return ExitCode::SUCCESS;
  }
  let code = status.code().and_then(|code| u8::try_from(code).ok()).filter(|code| *code != 0);
  ExitCode::from(code.unwrap_or(1))
}
