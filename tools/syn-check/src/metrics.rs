// SPDX-License-Identifier: Apache-2.0

//! Cyclomatic and cognitive complexity metrics built on `syn`.

mod bucket_summary;
mod complexity;
mod complexity_stats;
mod file_analysis;
mod file_metric;
mod format;
mod function_metric;
mod metrics_options;
mod metrics_report;
mod scope;
mod summary;

use std::{
  collections::BTreeMap,
  fs,
  path::{Path, PathBuf},
  time::Instant,
};

pub use bucket_summary::BucketSummary;
pub use complexity_stats::ComplexityStats;
pub use file_analysis::FileAnalysis;
pub use file_metric::FileMetric;
pub use function_metric::FunctionMetric;
pub use metrics_options::MetricsOptions;
pub use metrics_report::MetricsReport;
pub use scope::Scope;

use crate::{
  cargo_targets, parse_failure::ParseFailure, run_error::RunError, source_file::SourceFile, workspace::Workspace,
};

pub(crate) fn analyze_parsed(source: &SourceFile, classify_path: &Path) -> Vec<FunctionMetric> {
  source
    .ast()
    .map(|syntax| complexity::analyze_file(source.path(), classify_path, source.text(), syntax).functions)
    .unwrap_or_default()
}

/// Parses and analyzes a single Rust source snippet for tests and callers.
use std::slice;
pub fn analyze_source(path: &Path, text: &str) -> FileAnalysis {
  let source = SourceFile::from_text(path, text.to_string());
  match source.ast() {
    | Some(syntax) => complexity::analyze_file(path, path, text, syntax),
    | None => FileAnalysis {
      file_metric: FileMetric {
        file: path.to_path_buf(),
        crate_name: scope::crate_name_for_path(path),
        scope: scope::file_scope(path, &[]),
        lines: text.lines().count(),
        sloc: complexity::count_sloc(text),
      },
      functions: Vec::new(),
    },
  }
}

/// Runs complexity analysis over every `.rs` file under `roots`.
pub fn run(roots: &[PathBuf], options: &MetricsOptions) -> Result<MetricsReport, RunError> {
  let started = Instant::now();
  let discovered = discover_with_classification_paths(roots)?;
  let workspace = Workspace::new();
  let mut file_metrics = Vec::with_capacity(discovered.len());
  let mut function_metrics = Vec::new();
  let mut parse_failures = Vec::new();

  for (path, classify_path) in discovered {
    let Ok(source) = SourceFile::load(&path) else {
      parse_failures.push(ParseFailure { path, message: "the file cannot be read as UTF-8 text".to_string() });
      continue;
    };
    let Some(syntax) = source.ast() else {
      let message = source.parse_error().unwrap_or("parse failure").to_string();
      parse_failures.push(ParseFailure { path, message });
      continue;
    };
    let crate_name = cargo_targets::crate_dir(&path)
      .filter(|dir| {
        !dir.as_os_str().is_empty()
          && path.strip_prefix(dir).is_ok_and(|rel| !rel.components().any(|c| c.as_os_str() == "crates"))
      })
      .and_then(|dir| workspace.package_name(&dir))
      .unwrap_or_else(|| scope::crate_name_for_path(&classify_path));
    let analysis = complexity::analyze_file_with_crate(&path, &classify_path, crate_name, source.text(), syntax);
    file_metrics.push(analysis.file_metric);
    function_metrics.extend(analysis.functions);
  }

  let (summaries, prod_total, test_total) = summary::aggregate(&file_metrics, &function_metrics);
  let worst_functions = summary::worst_functions(&function_metrics, options.top);

  Ok(MetricsReport {
    repo: options.repo.clone(),
    files_analyzed: file_metrics.len(),
    parse_failures,
    summaries,
    prod_total,
    test_total,
    worst_functions,
    elapsed: started.elapsed(),
  })
}

fn discover_with_classification_paths(roots: &[PathBuf]) -> Result<Vec<(PathBuf, PathBuf)>, RunError> {
  let mut by_path: BTreeMap<PathBuf, PathBuf> = BTreeMap::new();
  for root in roots {
    let is_dir = fs::metadata(root).map_err(|error| RunError::Io(root.clone(), error))?.is_dir();
    let files = Workspace::discover(slice::from_ref(root))?;
    let strip_base = if is_dir && root.is_absolute() { classification_base(root) } else { None };
    for path in files {
      let classify_path = match &strip_base {
        | Some(base) => path.strip_prefix(base).map(Path::to_path_buf).unwrap_or_else(|_| path.clone()),
        | None => path.clone(),
      };
      by_path.entry(path).or_insert(classify_path);
    }
  }
  Ok(by_path.into_iter().collect())
}

fn classification_base(root: &Path) -> Option<PathBuf> {
  for ancestor in root.ancestors() {
    if ancestor.join(".git").exists() {
      return Some(ancestor.to_path_buf());
    }
    let manifest = ancestor.join("Cargo.toml");
    if manifest.is_file() && fs::read_to_string(&manifest).is_ok_and(|text| text.contains("[workspace]")) {
      return Some(ancestor.to_path_buf());
    }
  }
  for ancestor in root.ancestors().skip(1) {
    if matches!(ancestor.file_name().and_then(|n| n.to_str()), Some("crates" | "tools")) {
      return ancestor.parent().map(Path::to_path_buf);
    }
  }
  if matches!(root.file_name().and_then(|n| n.to_str()), Some("crates" | "tools" | "examples" | "benches" | "tests")) {
    return root.parent().map(Path::to_path_buf);
  }
  Some(root.to_path_buf())
}
