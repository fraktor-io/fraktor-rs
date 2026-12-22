// SPDX-License-Identifier: Apache-2.0
//! Executes every named run of the specs under `tools/` (Refs #2279).
//!
//! `quint-tool-runs --event <event>`, used by the `quint` job of `ci.yml`:
//! - `pull_request`: the specs whose content, imports or registration changed since `HEAD^1`, or
//!   every spec when quint or this program changed.
//! - any other event: every spec.
//!
//! Exits 1 when a run was not executed or failed, or when a spec defines no run. `--list` prints
//! the specs instead of checking them. `--root <dir>` names another repository root.

use std::{
  collections::BTreeSet,
  env, fs,
  path::{Path, PathBuf},
  process::ExitCode,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Mutex,
  },
  thread,
};

use quint_tool_runs_domain::{is_checked, verdict, Verdict};
use workflow_verify::quint_tool_runs::{list_tool_specs, observe_spec, tool_change, Observed, RunName, ToolChange};

const USAGE: &str = "usage: quint-tool-runs [--root <dir>] (--event <event> | --list)";

enum Mode {
  List,
  Event(String),
}

fn parse_args(args: &[String]) -> Option<(PathBuf, Mode)> {
  let (root, rest) = match args {
    | [flag, root, rest @ ..] if flag == "--root" => (PathBuf::from(root), rest),
    | rest => (PathBuf::from("."), rest),
  };
  match rest {
    | [flag] if flag == "--list" => Some((root, Mode::List)),
    | [flag, event] if flag == "--event" && !event.is_empty() => Some((root, Mode::Event(event.clone()))),
    | _ => None,
  }
}

fn main() -> ExitCode {
  let args: Vec<String> = env::args().skip(1).collect();
  let Some((root, mode)) = parse_args(&args) else {
    eprintln!("quint-tool-runs: {USAGE}");
    return ExitCode::from(2);
  };
  let result = match mode {
    | Mode::List => list_tool_specs(&root).map(|specs| {
      specs.iter().for_each(|spec| println!("{spec}"));
      true
    }),
    | Mode::Event(event) => check(&root, &event),
  };
  match result {
    | Ok(true) => ExitCode::SUCCESS,
    | Ok(false) => ExitCode::from(1),
    | Err(reason) => {
      eprintln!("quint-tool-runs: {reason}");
      ExitCode::from(1)
    },
  }
}

fn check(root: &Path, event: &str) -> Result<bool, String> {
  let pull_request = event == "pull_request";
  let change = if pull_request { tool_change(root, "HEAD^1")? } else { ToolChange::default() };
  change.notes.iter().for_each(|note| eprintln!("quint-tool-runs: {note}"));
  let all = list_tool_specs(root)?;
  if all.is_empty() {
    return Err("no .qnt file under tools/".to_string());
  }
  let specs: Vec<String> =
    all.into_iter().filter(|spec| is_checked(pull_request, change.runner, change.specs.contains(spec))).collect();

  let scratch = tempfile::tempdir().map_err(|err| format!("cannot create a temporary directory: {err}"))?;
  let results = observe_all(root, &specs, scratch.path())?;

  let mut executed = 0;
  let mut green = true;
  for (spec, observed) in specs.iter().zip(results) {
    executed += observed.passed.len() + observed.failed.len();
    green &= report(spec, &observed);
  }
  println!("quint-tool-runs: {} specs, {executed} runs executed", specs.len());
  Ok(green)
}

/// Observes the specs with `QUINT_CHECK_JOBS` workers (default 4), in the order of `specs`.
fn observe_all(root: &Path, specs: &[String], scratch: &Path) -> Result<Vec<Observed>, String> {
  let requested = env::var("QUINT_CHECK_JOBS").ok().and_then(|jobs| jobs.parse().ok()).filter(|&jobs| jobs > 0);
  let cpus = thread::available_parallelism().map_or(1, usize::from);
  let workers = requested.unwrap_or(4).min(cpus).min(specs.len());
  let next = AtomicUsize::new(0);
  let results: Mutex<Vec<(usize, Result<Observed, String>)>> = Mutex::new(Vec::new());
  thread::scope(|scope| {
    for _ in 0..workers {
      scope.spawn(|| loop {
        let index = next.fetch_add(1, Ordering::Relaxed);
        let Some(spec) = specs.get(index) else { break };
        let dir = scratch.join(index.to_string());
        let observed = fs::create_dir(&dir)
          .map_err(|err| format!("cannot create {}: {err}", dir.display()))
          .and_then(|()| observe_spec(root, spec, &dir));
        if let Ok(mut results) = results.lock() {
          results.push((index, observed));
        }
      });
    }
  });
  let mut results = results.into_inner().map_err(|_| "a worker panicked".to_string())?;
  results.sort_by_key(|(index, _)| *index);
  if results.len() != specs.len() {
    return Err(format!("{} of {} specs were observed", results.len(), specs.len()));
  }
  results.into_iter().map(|(_, observed)| observed).collect()
}

fn names(runs: &BTreeSet<RunName>) -> String {
  runs.iter().map(|(module, run)| format!("{module}::{run}")).collect::<Vec<_>>().join(", ")
}

/// Prints the result of one spec and returns whether it passed.
fn report(spec: &str, observed: &Observed) -> bool {
  let reason = match verdict(observed.facts()) {
    | Verdict::Passed => {
      println!("quint-tool-runs: {spec}: passed ({} runs)", observed.passed.len());
      return true;
    },
    | Verdict::Unreadable => "unreadable".to_string(),
    | Verdict::NoRun => "no-run: define a run whose name ends in Test".to_string(),
    | Verdict::NotExecuted => {
      format!("not-executed: {} (quint test executes only runs whose names end in Test)", names(&observed.unexecuted()))
    },
    | Verdict::Failed if observed.failed.is_empty() => "failed: quint test did not exit 0".to_string(),
    | Verdict::Failed => format!("failed: {}", names(&observed.failed)),
  };
  eprintln!("quint-tool-runs: {spec}: {reason}");
  observed.errors.iter().for_each(|error| eprintln!("  {error}"));
  false
}
