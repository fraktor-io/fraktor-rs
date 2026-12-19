// SPDX-License-Identifier: Apache-2.0
//! `mbt-quint-path <root>` (#1819): every `.github/workflows/ci.yml` line that runs
//! `scripts/mbt_test_selection.py` for a job and step that an MBT registration of mode
//! `quint-connect` names must start with `PATH="$PWD/node_modules/.bin:$PATH" `. quint-connect
//! spawns the bare command `quint`, which `ubuntu-latest` lacks and the self-hosted image provides
//! in its own version. `workflows_domain::runs_pinned_quint` decides each line.
use std::{collections::BTreeSet, fs, path::Path};

use serde_json::Value;
use workflows_domain::{runs_pinned_quint, QuintPath, SelectionLine};

/// The prefix that puts the quint `npm ci` installs first on `PATH`.
const PINNED_PATH: &str = r#"PATH="$PWD/node_modules/.bin:$PATH" "#;
const SELECTION: &str = "scripts/mbt_test_selection.py --job ";

pub fn execute(args: &[String]) -> Result<(), String> {
  let [_, root] = args else {
    return Err("usage: xtask mbt-quint-path <repository root>".into());
  };
  enforce(Path::new(root))?;
  println!("ok");
  Ok(())
}

/// Print every selection line that replays Quint without the pinned quint and fail if there is one.
pub fn enforce(root: &Path) -> Result<(), String> {
  let replayed = quint_connect_steps(root)?;
  let path = root.join(".github/workflows/ci.yml");
  let text = fs::read(&path).map_err(|err| format!("read {}: {err}", path.display()))?;
  let ci: Value = pr_signal_yaml::parse(&text).map_err(|err| format!("parse {}: {err}", path.display()))?;
  let mut violations = vec![];
  for (job, steps) in ci["jobs"].as_object().into_iter().flatten() {
    for run in steps["steps"].as_array().into_iter().flatten().filter_map(|step| step["run"].as_str()) {
      for line in run.lines().map(str::trim) {
        let Some(selected) = selected_step(line) else { continue };
        let path = if line.starts_with(PINNED_PATH) { QuintPath::Pinned } else { QuintPath::Inherited };
        if !runs_pinned_quint(SelectionLine { replays_quint: replayed.contains(&selected), path }) {
          violations.push(format!("ci.yml job {job}: {line}"));
        }
      }
    }
  }
  for violation in &violations {
    eprintln!("{violation}");
  }
  if violations.is_empty() {
    return Ok(());
  }
  Err(format!(
    "{} MBT selection line(s) replay Quint through quint-connect without the pinned quint; start them with \
     {PINNED_PATH}(#1819)",
    violations.len()
  ))
}

/// The `--job` and `--step` a selection line passes, with the step's double quotes removed.
fn selected_step(line: &str) -> Option<(String, String)> {
  let (_, rest) = line.split_once(SELECTION)?;
  let (job, rest) = rest.split_once(" run --step \"")?;
  let (step, _) = rest.split_once('"')?;
  Some((job.to_owned(), step.to_owned()))
}

/// The job and step of every registration under `mbt-replays/` whose mode is `quint-connect`.
fn quint_connect_steps(root: &Path) -> Result<BTreeSet<(String, String)>, String> {
  let directory = root.join("mbt-replays");
  let mut steps = BTreeSet::new();
  for entry in fs::read_dir(&directory).map_err(|err| format!("read {}: {err}", directory.display()))? {
    let path = entry.map_err(|err| format!("read {}: {err}", directory.display()))?.path();
    if path.extension().is_none_or(|ext| ext != "json") {
      continue;
    }
    let text = fs::read_to_string(&path).map_err(|err| format!("read {}: {err}", path.display()))?;
    let entry: Value = serde_json::from_str(&text).map_err(|err| format!("parse {}: {err}", path.display()))?;
    if let ("quint-connect", Some(job), Some(step)) =
      (entry["mode"].as_str().unwrap_or_default(), entry["job"].as_str(), entry["step"].as_str())
    {
      steps.insert((job.to_owned(), step.to_owned()));
    }
  }
  Ok(steps)
}
