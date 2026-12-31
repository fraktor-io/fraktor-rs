// SPDX-License-Identifier: Apache-2.0
//! `xtask qnt-coverage` (#3006): how much of the state and action variants declared in `.qnt` specs
//! the cached ITF traces exercise.
//!
//! A measurement, not a gate: a finished scan succeeds whatever the numbers are, and neither
//! `quint` nor Apalache runs. An unreadable cache is an error.
//!
//! `--pekko-specs` measures something else: which `*Spec` tests of Pekko the `interface` specs
//! cite.

mod actions;
mod alternatives;
mod extent;
mod measure;
mod model;
mod pekko_report;
mod pekko_specs;
mod report;
mod scope;
mod shape;
mod source;
mod trace;

use std::{
  collections::BTreeMap,
  fs,
  path::{Path, PathBuf},
  sync::atomic::{AtomicUsize, Ordering},
  thread,
};

use measure::Observed;
use model::Model;
use pekko_report::PekkoReport;
use report::{SpecReport, WorkspaceReport};
use serde::Serialize;
use source::SpecSource;
use trace::{SpecTraces, TracePath};

#[cfg(test)]
#[path = "qnt_coverage_test.rs"]
mod tests;

const USAGE: &str = "usage: xtask qnt-coverage [--pekko-specs [--pekko-root <dir>]] [--json] [--path <spec-or-dir>] \
                     [root]";

/// More readers than this only compete for the disk on a shared machine.
const MAX_READERS: usize = 8;

/// Every parsed spec by repository-relative path, or why it could not be parsed.
type Sources = BTreeMap<String, Result<SpecSource, String>>;

#[derive(Debug, PartialEq, Eq)]
struct Options {
  root:        PathBuf,
  path:        Option<String>,
  json:        bool,
  pekko_specs: bool,
  /// The checkout of Pekko that `--pekko-root` names.
  pekko_root:  Option<PathBuf>,
}

pub(crate) fn execute(args: &[String]) -> Result<(), String> {
  let options = parse_args(args)?;
  let filter = options.path.as_deref();
  if options.pekko_specs {
    let report = pekko_specs::scan(&options.root, filter, options.pekko_root.as_deref())?;
    print_report(&report, options.json, PekkoReport::to_text)
  } else {
    print_report(&scan(&options.root, filter)?, options.json, WorkspaceReport::to_text)
  }
}

fn print_report<T: Serialize>(report: &T, json: bool, to_text: fn(&T) -> String) -> Result<(), String> {
  if json {
    let text = serde_json::to_string_pretty(report).map_err(|e| format!("cannot write the report: {e}"))?;
    println!("{text}");
  } else {
    print!("{}", to_text(report));
  }
  Ok(())
}

fn parse_args(args: &[String]) -> Result<Options, String> {
  let mut root = None;
  let mut path = None;
  let mut json = false;
  let mut pekko_specs = false;
  let mut pekko_root = None;
  let mut iter = args.iter();
  while let Some(arg) = iter.next() {
    match arg.as_str() {
      | "--json" => json = true,
      | "--path" => path = Some(iter.next().ok_or(USAGE)?.clone()),
      | "--pekko-specs" => pekko_specs = true,
      | "--pekko-root" => pekko_root = Some(PathBuf::from(iter.next().ok_or(USAGE)?)),
      | flag if flag.starts_with('-') => return Err(format!("unknown option `{flag}`\n{USAGE}")),
      | positional if root.is_none() => root = Some(PathBuf::from(positional)),
      | extra => return Err(format!("unexpected argument `{extra}`\n{USAGE}")),
    }
  }
  if pekko_root.is_some() && !pekko_specs {
    return Err(format!("`--pekko-root` needs `--pekko-specs`\n{USAGE}"));
  }
  Ok(Options { root: root.unwrap_or_else(|| PathBuf::from(".")), path, json, pekko_specs, pekko_root })
}

/// Measures every spec under `root`, or only those at or below the root-relative `filter`.
fn scan(root: &Path, filter: Option<&str>) -> Result<WorkspaceReport, String> {
  let paths = spec_paths(root)?;
  let sources = paths.iter().map(|path| Ok((path.clone(), read_source(root, path)?))).collect::<Result<_, String>>()?;
  let selected = at_or_below(paths, filter)?;
  let traces = trace::read_manifests(root)?;
  Ok(WorkspaceReport::new(measure_all(root, &selected, &sources, &traces)?))
}

/// Every `.qnt` spec under `root`, sorted.
fn spec_paths(root: &Path) -> Result<Vec<String>, String> {
  let mut paths = Vec::new();
  discover(root, "", &mut paths)?;
  paths.sort();
  Ok(paths)
}

/// The paths at or below the root-relative `filter`. It is an error when there is none.
fn at_or_below(paths: Vec<String>, filter: Option<&str>) -> Result<Vec<String>, String> {
  let Some(filter) = filter else { return Ok(paths) };
  let wanted = Path::new(filter.strip_prefix("./").unwrap_or(filter));
  let below: Vec<_> = paths.into_iter().filter(|path| Path::new(path).starts_with(wanted)).collect();
  if below.is_empty() {
    return Err(format!("no `.qnt` spec at or below `{filter}`"));
  }
  Ok(below)
}

fn discover(root: &Path, relative: &str, found: &mut Vec<String>) -> Result<(), String> {
  let dir = root.join(relative);
  let entries = fs::read_dir(&dir).map_err(|e| format!("cannot list `{}`: {e}", dir.display()))?;
  for entry in entries {
    let entry = entry.map_err(|e| format!("cannot list `{}`: {e}", dir.display()))?;
    let kind = entry.file_type().map_err(|e| format!("cannot inspect `{}`: {e}", entry.path().display()))?;
    let name = entry.file_name().to_string_lossy().into_owned();
    let path = if relative.is_empty() { name.clone() } else { format!("{relative}/{name}") };
    if kind.is_dir() {
      let skipped = name.starts_with('.') || matches!(name.as_str(), "target" | "node_modules" | "itf-cache");
      if !skipped {
        discover(root, &path, found)?;
      }
    } else if kind.is_file() && name.ends_with(".qnt") {
      found.push(path);
    }
  }
  Ok(())
}

fn read_source(root: &Path, path: &str) -> Result<Result<SpecSource, String>, String> {
  let text = fs::read_to_string(root.join(path)).map_err(|e| format!("cannot read `{path}`: {e}"))?;
  Ok(SpecSource::parse(path, &text))
}

fn measure_all(
  root: &Path,
  specs: &[String],
  sources: &Sources,
  traces: &BTreeMap<String, SpecTraces>,
) -> Result<Vec<SpecReport>, String> {
  let none = SpecTraces::default();
  let traces_of = |path: &String| traces.get(path).unwrap_or(&none);
  let models: Vec<_> = specs.iter().map(|path| Model::new(path, sources)).collect();
  let mut files = Vec::new();
  for (spec, model) in models.iter().enumerate() {
    let model = model.as_ref().ok();
    files.extend(traces_of(&specs[spec]).positive.iter().map(|trace| TraceFile { spec, model, trace }));
  }
  let observed = observe_all(root, &files)?;
  let nothing = Observed::default();
  let reports = specs.iter().zip(&models).enumerate().map(|(spec, (path, model))| {
    measure::report(path, traces_of(path), model.as_ref(), observed.get(&spec).unwrap_or(&nothing))
  });
  Ok(reports.collect())
}

struct TraceFile<'a> {
  spec:  usize,
  /// None for a spec that cannot be parsed. Its files must be readable all the same.
  model: Option<&'a Model<'a>>,
  trace: &'a TracePath,
}

/// Reads the trace files on several threads and returns what they show, by the index of the spec.
fn observe_all<'a>(root: &Path, files: &[TraceFile<'a>]) -> Result<BTreeMap<usize, Observed<'a>>, String> {
  let readers = thread::available_parallelism().map_or(1, usize::from).min(MAX_READERS);
  let next = AtomicUsize::new(0);
  let work = || {
    let mut seen: BTreeMap<usize, Observed<'a>> = BTreeMap::new();
    while let Some(file) = files.get(next.fetch_add(1, Ordering::Relaxed)) {
      seen.entry(file.spec).or_default().read(root, file.trace, file.model)?;
    }
    Ok::<_, String>(seen)
  };
  thread::scope(|scope| {
    let handles: Vec<_> = (0..readers).map(|_| scope.spawn(work)).collect();
    let mut all: BTreeMap<usize, Observed<'a>> = BTreeMap::new();
    for handle in handles {
      for (spec, seen) in handle.join().map_err(|_| "a trace reader panicked".to_owned())?? {
        all.entry(spec).or_default().merge(seen);
      }
    }
    Ok(all)
  })
}
