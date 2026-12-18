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

use crate::{parse_failure::ParseFailure, run_error::RunError, source_file::SourceFile, workspace::Workspace};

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

/// Function metrics of an already parsed file, classified by `classify_path`.
pub(crate) fn analyze_parsed(classify_path: &Path, text: &str, syntax: &syn::File) -> Vec<FunctionMetric> {
  complexity::analyze_file(classify_path, classify_path, text, syntax).functions
}

/// Runs complexity analysis over every `.rs` file under `roots`.
pub fn run(roots: &[PathBuf], options: &MetricsOptions) -> Result<MetricsReport, RunError> {
  let started = Instant::now();
  let discovered = discover_with_classification_paths(roots)?;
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
    let analysis = complexity::analyze_file(&path, &classify_path, source.text(), syntax);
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
  }
  if let Some(parent) = root.parent()
    && matches!(parent.file_name().and_then(|n| n.to_str()), Some("crates" | "tools"))
  {
    return parent.parent().map(Path::to_path_buf);
  }
  if matches!(root.file_name().and_then(|n| n.to_str()), Some("crates" | "tools" | "examples" | "benches" | "tests")) {
    return root.parent().map(Path::to_path_buf);
  }
  Some(root.to_path_buf())
}
