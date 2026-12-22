// SPDX-License-Identifier: Apache-2.0
//! Executes the named runs of the specs under `tools/` and compares the runs `quint parse` lists
//! with the runs `quint test` reports (Refs #2279).

use std::{
  collections::{hash_map::RandomState, BTreeSet},
  fs,
  hash::{BuildHasher, Hasher},
  path::{Path, PathBuf},
  process::{Command, Output},
};

use quint_tool_runs_domain::SpecRuns;
use serde_json::Value;

use crate::quint_content::{changed_paths, select_specs, FileTree, GitTree, WorkTree};

/// A run, named by its module and its own name.
pub type RunName = (String, String);

/// What quint reported for one spec.
#[derive(Clone, Debug, Default)]
pub struct Observed {
  pub readable: bool,
  pub defined:  BTreeSet<RunName>,
  pub passed:   BTreeSet<RunName>,
  pub failed:   BTreeSet<RunName>,
  /// The messages of the quint calls that did not exit 0.
  pub errors:   Vec<String>,
}

impl Observed {
  /// The defined runs that quint reported neither as passed nor as failed.
  pub fn unexecuted(&self) -> BTreeSet<RunName> {
    self.defined.iter().filter(|run| !self.passed.contains(*run) && !self.failed.contains(*run)).cloned().collect()
  }

  pub fn facts(&self) -> SpecRuns {
    SpecRuns {
      readable:    self.readable,
      defines_run: !self.defined.is_empty(),
      all_ran:     self.unexecuted().is_empty(),
      none_failed: self.failed.is_empty() && self.errors.is_empty(),
    }
  }
}

fn tool_specs(tree: &mut dyn FileTree) -> Result<Vec<String>, String> {
  Ok(tree.list_qnt_files()?.into_iter().filter(|path| path.starts_with("tools/")).collect())
}

/// Every `.qnt` file under `tools/` of the working tree.
pub fn list_tool_specs(root: &Path) -> Result<Vec<String>, String> {
  tool_specs(&mut WorkTree::new(root.to_path_buf()))
}

/// The files and directories (`/` at the end) that decide how a run is executed or which spec is
/// chosen: the pinned quint with its patch, its evaluator, and this program.
pub const RUNNER_INPUTS: &[&str] = &[
  "package.json",
  "package-lock.json",
  "patches/",
  ".github/actions/quint-evaluator/",
  "tools/xtask/quint-pr-specs-domain/",
  "tools/xtask/quint-tool-runs-domain/",
  "tools/xtask/src/bin/quint-tool-runs.rs",
  "tools/xtask/src/quint_content.rs",
  "tools/xtask/src/quint_tool_runs.rs",
  "tools/xtask/xtask/src/bin/quint_shim.rs",
];

/// Whether `path` is one of `RUNNER_INPUTS` or below one of its directories.
pub fn is_runner_input(path: &str) -> bool {
  RUNNER_INPUTS.iter().any(|input| path == *input || (input.ends_with('/') && path.starts_with(input)))
}

/// What a pull request changes under `tools/`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ToolChange {
  pub runner: bool,
  /// The specs whose content, imports or registration changed.
  pub specs:  BTreeSet<String>,
  /// Why a spec could not be compared with the base.
  pub notes:  Vec<String>,
}

/// Compares the working tree with `base`. No other step typechecks the specs under `tools/`, so a
/// moved or comment-only spec counts as changed.
pub fn tool_change(root: &Path, base: &str) -> Result<ToolChange, String> {
  let changed = changed_paths(root, base, "HEAD")?;
  let mut base_tree = GitTree::new(root.to_path_buf(), base)?;
  let mut head_tree = WorkTree::new(root.to_path_buf());
  let targets = tool_specs(&mut head_tree)?;
  let candidates = tool_specs(&mut base_tree)?;
  let selection = select_specs(&mut base_tree, &mut head_tree, &changed, &targets, &candidates, &BTreeSet::new())?;
  Ok(ToolChange {
    runner: changed.iter().any(|path| is_runner_input(path)),
    specs:  selection.full.into_iter().chain(selection.typecheck).collect(),
    notes:  selection.notes,
  })
}

/// Runs `quint <args> --out=<out> <spec>` and reads the JSON it wrote.
fn quint_json(root: &Path, args: &[&str], out: &Path, spec: &str) -> Result<(Output, Option<Value>), String> {
  let quint = root.join("node_modules/.bin/quint");
  let output = Command::new(&quint)
    .current_dir(root)
    .args(args)
    .arg(format!("--out={}", out.display()))
    .arg(spec)
    .output()
    .map_err(|err| format!("cannot run {}: {err}", quint.display()))?;
  let json = fs::read_to_string(out).ok().and_then(|text| serde_json::from_str(&text).ok());
  Ok((output, json))
}

fn describe(output: &Output, json: Option<&Value>) -> String {
  let stderr = String::from_utf8_lossy(&output.stderr);
  let errors =
    json.and_then(|value| value.get("errors")).filter(|errors| errors.as_array().is_some_and(|e| !e.is_empty()));
  format!("{} {} {}", output.status, stderr.trim(), errors.map(Value::to_string).unwrap_or_default()).trim().to_string()
}

fn defined_runs(parsed: &Value) -> Option<BTreeSet<RunName>> {
  let mut runs = BTreeSet::new();
  for module in parsed.get("modules")?.as_array()? {
    let module_name = module.get("name")?.as_str()?;
    for declaration in module.get("declarations")?.as_array()? {
      if declaration.get("qualifier").and_then(Value::as_str) == Some("run") {
        runs.insert((module_name.to_string(), declaration.get("name")?.as_str()?.to_string()));
      }
    }
  }
  Some(runs)
}

fn reported(tested: &Value, key: &str, module: &str) -> BTreeSet<RunName> {
  let names = tested.get(key).and_then(Value::as_array).into_iter().flatten().filter_map(Value::as_str);
  names.map(|name| (module.to_string(), name.to_string())).collect()
}

/// The samples `quint test` takes of a run with a choice when it gets no seed.
const MAX_SAMPLES: &str = "--max-samples=10000";

/// A fresh seed for each call. `--out` keeps quint from printing the seed it chose, and without it
/// a failure that few seeds reach could not be reproduced.
fn fresh_seed() -> String {
  format!("--seed={:#x}", RandomState::new().build_hasher().finish())
}

/// Lists the runs of every module of `spec` and executes them, one `quint test` per module.
/// `scratch` is a directory only this call writes to.
pub fn observe_spec(root: &Path, spec: &str, scratch: &Path) -> Result<Observed, String> {
  let (output, parsed) = quint_json(root, &["parse"], &scratch.join("parse.json"), spec)?;
  let defined = parsed.as_ref().filter(|_| output.status.success()).and_then(defined_runs);
  let Some(defined) = defined else {
    let errors = vec![format!("quint parse: {}", describe(&output, parsed.as_ref()))];
    return Ok(Observed { errors, ..Observed::default() });
  };
  let modules: BTreeSet<String> = defined.iter().map(|(module, _)| module.clone()).collect();
  let mut observed = Observed { readable: true, defined, ..Observed::default() };
  for (index, module) in modules.iter().enumerate() {
    let out: PathBuf = scratch.join(format!("test-{index}.json"));
    let (main, seed) = (format!("--main={module}"), fresh_seed());
    let (output, tested) = quint_json(root, &["test", &main, &seed, MAX_SAMPLES], &out, spec)?;
    if let Some(tested) = &tested {
      observed.passed.extend(reported(tested, "passed", module));
      observed.failed.extend(reported(tested, "failed", module));
    }
    if !output.status.success() {
      let reason = describe(&output, tested.as_ref());
      observed.errors.push(format!("{reason}: node_modules/.bin/quint test {main} {seed} {MAX_SAMPLES} {spec}"));
    }
  }
  Ok(observed)
}
