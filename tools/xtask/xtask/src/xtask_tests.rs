// SPDX-License-Identifier: Apache-2.0
//! `xtask xtask-tests [--root DIR]`: whether a required step runs every test target of every member
//! of the `tools/xtask` workspace (#1805).
//!
//! The targets come from `cargo metadata` of `tools/xtask/Cargo.toml`, so they follow Cargo's own
//! discovery: every `lib`, `bin` and `test` target of every member, whatever its `test` key says.
//! Each `cargo test` line of the `Workflow replays` step of ci.yml is resolved to the set of
//! targets it runs. A line resolves only when it is written with the flags this reader knows (`-j`,
//! `--locked`, `--manifest-path`, `-p`, `--lib`, `--bin`, `--test`, each with a separate value),
//! behind nothing but environment assignments or the `mbt_test_selection.py run` wrapper, and with
//! nothing after it; any other form (`--test=X`, `--no-run`, `--workspace`, `--exclude`, a test
//! name filter, `-- --ignored`, `|| true`) counts as running nothing, so the check fails closed. A
//! target with `required-features` is never counted, nor is a `test = false` target unless a line
//! names it. For each target the command asks `workflows_domain::xtask_test_run` and prints
//! `<package>\t<kind>\t<target>\t<code>`, and it fails naming every target no required step runs.
//! The `Workflow replays` step runs this command, and the parity check of `check-workflows` keeps
//! `scripts/check_pr.sh` running the same commands as the step.
use std::{
  env,
  error::Error,
  fs,
  path::{Path, PathBuf},
  process::Command,
};

use serde_json::Value;
use workflows_domain::{contract::XTASK_TESTS_ELSEWHERE, xtask_test_run, XtaskTestRun, XtaskTestTarget};

type Result<T> = std::result::Result<T, Box<dyn Error>>;

const MANIFEST: &str = "tools/xtask/Cargo.toml";
const ROOT_PACKAGE: &str = "workflow-verify";
const PACKAGE: &str = "xtask";
const STEP: &str = "Workflow replays";
const WRAPPER: &str = "scripts/mbt_test_selection.py";

/// One `lib`, `bin` or `test` target of a workspace member, as `cargo metadata` lists it.
pub(crate) struct Target {
  pub(crate) package: String,
  pub(crate) kind:    &'static str,
  pub(crate) name:    String,
  file:               PathBuf,
  /// The target's `test` key: whether a `cargo test` that names no target runs it.
  default_run:        bool,
  /// The target has `required-features`, which no resolved line enables.
  gated:              bool,
}

fn targets(root: &Path) -> Result<Vec<Target>> {
  let cargo = env::var("CARGO").unwrap_or_else(|_| "cargo".into());
  let output = Command::new(cargo)
    .args(["metadata", "--no-deps", "--offline", "--format-version", "1", "--manifest-path"])
    .arg(root.join(MANIFEST))
    .output()?;
  if !output.status.success() {
    return Err(format!("cargo metadata {MANIFEST}: {}", String::from_utf8_lossy(&output.stderr)).into());
  }
  let metadata: Value = serde_json::from_slice(&output.stdout)?;
  let mut targets = vec![];
  for package in metadata["packages"].as_array().ok_or("cargo metadata: no packages")? {
    let package_name = package["name"].as_str().ok_or("cargo metadata: package without a name")?;
    for target in package["targets"].as_array().into_iter().flatten() {
      let kinds = target["kind"].as_array().ok_or("cargo metadata: target without a kind")?;
      let kind = if kinds.iter().any(|kind| kind == "test") {
        "test"
      } else if kinds.iter().any(|kind| kind == "bin") {
        "bin"
      } else if kinds.iter().any(|kind| matches!(kind.as_str(), Some("lib" | "rlib" | "proc-macro"))) {
        "lib"
      } else {
        continue;
      };
      targets.push(Target {
        package: package_name.to_owned(),
        kind,
        name: target["name"].as_str().ok_or("cargo metadata: target without a name")?.to_owned(),
        file: PathBuf::from(target["src_path"].as_str().ok_or("cargo metadata: target without a file")?),
        default_run: target["test"].as_bool().unwrap_or(false),
        gated: target["required-features"].as_array().is_some_and(|features| !features.is_empty()),
      });
    }
  }
  Ok(targets)
}

/// The targets one resolved `cargo test` line of `tools/xtask/Cargo.toml` runs.
#[derive(Default)]
struct Run {
  packages: Vec<String>,
  lib:      bool,
  bins:     Vec<String>,
  tests:    Vec<String>,
}

impl Run {
  fn runs(&self, target: &Target) -> bool {
    let package = if self.packages.is_empty() {
      target.package == ROOT_PACKAGE
    } else {
      self.packages.iter().any(|name| *name == target.package)
    };
    if !package || target.gated {
      return false;
    }
    if !self.lib && self.bins.is_empty() && self.tests.is_empty() {
      return target.default_run;
    }
    match target.kind {
      | "lib" => self.lib,
      | "bin" => self.bins.contains(&target.name),
      | _ => self.tests.contains(&target.name),
    }
  }
}

/// Whether the words before `cargo test` only set the environment or call the MBT selection wrapper
/// of this step, which runs the command it is given unchanged.
fn plain_prefix(words: &[String]) -> bool {
  let assignment = |word: &String| {
    word.split_once('=').is_some_and(|(name, _)| {
      !name.is_empty() && name.chars().all(|c| c.is_ascii_uppercase() || c.is_ascii_digit() || c == '_')
    })
  };
  let wrapper = matches!(
    words,
    [python, script, job, _, run, step, name, separator]
      if python == "python3" && script == WRAPPER && job == "--job" && run == "run" && step == "--step"
        && name == STEP && separator == "--"
  );
  wrapper || words.iter().all(assignment)
}

/// Resolves one shell line to the targets it runs, or `None` when it is not a `cargo test` of
/// `tools/xtask/Cargo.toml` written in a form this reader knows.
fn resolve(line: &str) -> Option<Run> {
  let line = line.trim();
  if line.starts_with('#') || !line.contains("cargo") {
    return None;
  }
  let words = shlex::split(line)?;
  let start = words.windows(2).position(|pair| pair[0] == "cargo" && pair[1] == "test")?;
  if !plain_prefix(&words[..start]) {
    return None;
  }
  let mut run = Run::default();
  let mut manifest = None;
  let mut args = words[start + 2..].iter();
  let value = |next: Option<&String>| next.filter(|value| !value.starts_with('-')).cloned();
  while let Some(arg) = args.next() {
    match arg.as_str() {
      | "--locked" => (),
      | "-j" => {
        value(args.next())?.parse::<usize>().ok()?;
      },
      | jobs if jobs.strip_prefix("-j").is_some_and(|count| count.parse::<usize>().is_ok()) => (),
      | "--manifest-path" => manifest = Some(value(args.next())?),
      | "-p" | "--package" => run.packages.push(value(args.next())?),
      | "--lib" => run.lib = true,
      | "--bin" => run.bins.push(value(args.next())?),
      | "--test" => run.tests.push(value(args.next())?),
      | _ => return None,
    }
  }
  (manifest.as_deref() == Some(MANIFEST)).then_some(run)
}

fn step_run(ci: &Value) -> Result<&str> {
  ["check-tests", "check"]
    .iter()
    .filter_map(|job| ci["jobs"][*job]["steps"].as_array())
    .flatten()
    .find(|step| step["name"] == STEP)
    .and_then(|step| step["run"].as_str())
    .ok_or_else(|| format!("ci.yml: no {STEP} step in check-tests or check").into())
}

fn elsewhere(root: &Path, target: &Target) -> Result<bool> {
  if target.package != PACKAGE || target.kind != "test" {
    return Ok(false);
  }
  for (name, file, command) in XTASK_TESTS_ELSEWHERE {
    if *name != target.name {
      continue;
    }
    let text = fs::read_to_string(root.join(file)).map_err(|e| format!("{file}: {e}"))?;
    if text.lines().map(str::trim).any(|line| !line.starts_with('#') && line.contains(command)) {
      return Ok(true);
    }
  }
  Ok(false)
}

/// How a required step runs each target of each workspace member, in Cargo's order.
pub(crate) fn runs(root: &Path, ci: &Value) -> Result<Vec<(Target, XtaskTestRun)>> {
  let targets = targets(root)?;
  let resolved: Vec<Run> = step_run(ci)?.replace("\\\n", " ").lines().filter_map(resolve).collect();
  let ran = |target: &Target| resolved.iter().any(|run| run.runs(target));
  let mut rows = vec![];
  for target in &targets {
    let named = ran(target);
    let root_run = target.package != ROOT_PACKAGE
      && targets.iter().any(|other| other.package == ROOT_PACKAGE && other.file == target.file && ran(other));
    let facts = XtaskTestTarget { root: root_run, named, elsewhere: elsewhere(root, target)? };
    rows.push(xtask_test_run(&facts));
  }
  Ok(targets.into_iter().zip(rows).collect())
}

/// Fails naming every target no required step runs.
pub(crate) fn enforce(rows: &[(Target, XtaskTestRun)]) -> Result<()> {
  let unrun: Vec<_> = rows
    .iter()
    .filter(|(_, run)| *run == XtaskTestRun::Unrun)
    .map(|(target, _)| {
      format!(
        "{} {} target {} runs in no required step: run it with -p {} in the {STEP} step of ci.yml and \
         scripts/check_pr.sh (#1805)",
        target.package, target.kind, target.name, target.package
      )
    })
    .collect();
  if unrun.is_empty() {
    return Ok(());
  }
  Err(unrun.join("\n").into())
}

fn execute_in(args: &[String]) -> Result<()> {
  let root = match args {
    | [] => PathBuf::from("."),
    | [flag, dir] if flag == "--root" => PathBuf::from(dir),
    | _ => return Err("expected xtask-tests [--root DIR]".into()),
  };
  let ci: Value = pr_signal_yaml::parse(&fs::read(root.join(".github/workflows/ci.yml"))?)?;
  let rows = runs(&root, &ci)?;
  for (target, run) in &rows {
    println!("{}\t{}\t{}\t{}", target.package, target.kind, target.name, run.code());
  }
  enforce(&rows)
}

/// Runs the command; a failure prints its reason and returns 1.
pub fn execute(args: &[String]) -> u8 {
  match execute_in(args) {
    | Ok(()) => 0,
    | Err(error) => {
      eprintln!("{error}");
      1
    },
  }
}
