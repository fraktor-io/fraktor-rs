// SPDX-License-Identifier: Apache-2.0
//! `xtask xtask-tests [--root DIR]`: whether a required step runs every integration test target of
//! the `xtask` package (#1805).
//!
//! The targets come from `cargo metadata` of `tools/xtask/Cargo.toml`, so they follow Cargo's own
//! discovery. For each target the command reads the `cargo test` lines of the `Workflow replays`
//! step of ci.yml and the commands of `contract::XTASK_TESTS_ELSEWHERE`, asks
//! `workflows_domain::xtask_test_run`, and prints `<target>\t<code>`. It fails naming every target
//! no required step runs. The `Workflow replays` step runs this command, and the parity check of
//! `check-workflows` keeps `scripts/check_pr.sh` running the same commands as the step.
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

/// The test targets of one package: name and source file.
type Targets = Vec<(String, PathBuf)>;

fn test_targets(root: &Path) -> Result<(Targets, Targets)> {
  let cargo = env::var("CARGO").unwrap_or_else(|_| "cargo".into());
  let output = Command::new(cargo)
    .args(["metadata", "--no-deps", "--offline", "--format-version", "1", "--manifest-path"])
    .arg(root.join(MANIFEST))
    .output()?;
  if !output.status.success() {
    return Err(format!("cargo metadata {MANIFEST}: {}", String::from_utf8_lossy(&output.stderr)).into());
  }
  let metadata: Value = serde_json::from_slice(&output.stdout)?;
  let targets = |name: &str| -> Result<Targets> {
    let package = metadata["packages"]
      .as_array()
      .and_then(|packages| packages.iter().find(|package| package["name"] == name))
      .ok_or_else(|| format!("{MANIFEST}: no package {name}"))?;
    Ok(
      package["targets"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|target| target["kind"].as_array().is_some_and(|kinds| kinds.iter().any(|kind| kind == "test")))
        .filter_map(|target| Some((target["name"].as_str()?.to_owned(), PathBuf::from(target["src_path"].as_str()?))))
        .collect(),
    )
  };
  Ok((targets(PACKAGE)?, targets(ROOT_PACKAGE)?))
}

/// The packages and test targets one `cargo test` line of the step selects.
#[derive(Default)]
struct Selection {
  packages:  Vec<String>,
  workspace: bool,
  tests:     Vec<String>,
  all_tests: bool,
  selectors: bool,
}

impl Selection {
  fn runs(&self, package: &str, target: &str) -> bool {
    let package_selected = self.workspace
      || self.packages.iter().any(|name| name == package)
      || (self.packages.is_empty() && package == ROOT_PACKAGE);
    package_selected && (self.all_tests || !self.selectors || self.tests.iter().any(|name| name == target))
  }
}

/// Reads the `cargo test` of one shell line of `tools/xtask/Cargo.toml`, or `None` for any other
/// line.
fn selection(line: &str) -> Result<Option<Selection>> {
  let line = line.trim();
  if line.starts_with('#') || !line.contains("cargo ") {
    return Ok(None);
  }
  let words = shlex::split(line).ok_or_else(|| format!("{STEP}: unreadable line {line}"))?;
  let Some(start) = words.windows(2).position(|pair| pair[0] == "cargo" && pair[1] == "test") else {
    return Ok(None);
  };
  let mut selected = Selection::default();
  let mut manifest = None;
  let mut args = words[start + 2..].iter();
  while let Some(arg) = args.next() {
    match arg.as_str() {
      | "--" | "|" | "||" | "&&" | ";" => break,
      | "--manifest-path" => manifest = args.next().cloned(),
      | "-p" | "--package" => selected.packages.extend(args.next().cloned()),
      | "--workspace" | "--all" => selected.workspace = true,
      | "--test" => {
        selected.selectors = true;
        selected.tests.extend(args.next().cloned());
      },
      | "--tests" | "--all-targets" => selected.all_tests = true,
      | "--lib" | "--bins" | "--examples" | "--benches" | "--doc" => selected.selectors = true,
      | "--bin" | "--example" | "--bench" => {
        selected.selectors = true;
        args.next();
      },
      | "-j" | "--jobs" | "-F" | "--features" | "--target" | "--target-dir" | "--profile" | "--config" => {
        args.next();
      },
      | other => {
        if let Some(name) = other.strip_prefix("--package=") {
          selected.packages.push(name.into());
        }
      },
    }
  }
  Ok((manifest.as_deref() == Some(MANIFEST)).then_some(selected))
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

fn elsewhere(root: &Path, target: &str) -> Result<bool> {
  for (name, file, command) in XTASK_TESTS_ELSEWHERE {
    if *name != target {
      continue;
    }
    let text = fs::read_to_string(root.join(file)).map_err(|e| format!("{file}: {e}"))?;
    if text.lines().map(str::trim).any(|line| !line.starts_with('#') && line.contains(command)) {
      return Ok(true);
    }
  }
  Ok(false)
}

/// How a required step runs each integration test target of the `xtask` package, in Cargo's order.
pub(crate) fn runs(root: &Path, ci: &Value) -> Result<Vec<(String, XtaskTestRun)>> {
  let (targets, root_targets) = test_targets(root)?;
  let mut selections = vec![];
  for line in step_run(ci)?.replace("\\\n", " ").lines() {
    selections.extend(selection(line)?);
  }
  let mut rows = vec![];
  for (name, file) in targets {
    let named = selections.iter().any(|selection| selection.runs(PACKAGE, &name));
    let root_run = root_targets
      .iter()
      .filter(|(_, root_file)| *root_file == file)
      .any(|(root_name, _)| selections.iter().any(|selection| selection.runs(ROOT_PACKAGE, root_name)));
    let target = XtaskTestTarget { root: root_run, named, elsewhere: elsewhere(root, &name)? };
    rows.push((name, xtask_test_run(&target)));
  }
  Ok(rows)
}

/// Fails naming every target no required step runs.
pub(crate) fn enforce(rows: &[(String, XtaskTestRun)]) -> Result<()> {
  let unrun: Vec<_> = rows.iter().filter(|(_, run)| *run == XtaskTestRun::Unrun).map(|(name, _)| name).collect();
  if unrun.is_empty() {
    return Ok(());
  }
  Err(
    unrun
      .iter()
      .map(|name| {
        format!(
          "xtask test target {name} runs in no required step: name it with -p xtask in the {STEP} step of ci.yml \
           and scripts/check_pr.sh (#1805)"
        )
      })
      .collect::<Vec<_>>()
      .join("\n")
      .into(),
  )
}

fn execute_in(args: &[String]) -> Result<()> {
  let root = match args {
    | [] => PathBuf::from("."),
    | [flag, dir] if flag == "--root" => PathBuf::from(dir),
    | _ => return Err("expected xtask-tests [--root DIR]".into()),
  };
  let ci: Value = pr_signal_yaml::parse(&fs::read(root.join(".github/workflows/ci.yml"))?)?;
  let rows = runs(&root, &ci)?;
  for (name, run) in &rows {
    println!("{name}\t{}", run.code());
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
