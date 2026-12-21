// SPDX-License-Identifier: Apache-2.0
#[cfg(test)]
#[path = "summary_test.rs"]
mod tests;

use super::{report::Coverage, workspace::OMITTED_CRATES, Path, Result};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::{collections::BTreeMap, env, fmt::Write as _, fs, io::Write as _, path::PathBuf};

const TOP_UNCOVERED_LIMIT: usize = 15;
const MAX_FAILURE_DIAGNOSTICS: usize = 20;

#[derive(Debug, Default, Serialize, Deserialize)]
pub(super) struct RunMeta {
  pub(super) commit:        String,
  pub(super) test_command:  String,
  pub(super) runner_label:  String,
  pub(super) runner_os:     String,
  pub(super) runner_arch:   String,
  pub(super) cpu_count:     Option<usize>,
  pub(super) memory_mib:    Option<u64>,
  pub(super) build_seconds: Option<u64>,
  pub(super) test_seconds:  Option<u64>,
  pub(super) test_binaries: Option<usize>,
  pub(super) tests_passed:  Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CrateStats {
  pub(super) covered:    usize,
  pub(super) executable: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct FileUncovered {
  path:       String,
  covered:    usize,
  executable: usize,
  uncovered:  usize,
}

struct Breakdown {
  by_crate:         BTreeMap<String, CrateStats>,
  uncovered_files:  Vec<FileUncovered>,
  total_covered:    usize,
  total_executable: usize,
}

pub(super) fn load_run_meta() -> RunMeta {
  fs::read("diagnostics/run-meta.json")
    .ok()
    .and_then(|bytes| serde_json::from_slice(&bytes).ok())
    .unwrap_or_else(|| RunMeta {
      commit: env::var("GITHUB_SHA").unwrap_or_else(|_| "unknown".into()),
      test_command: "cargo test --locked --workspace --exclude fraktor-remote-port --tests".into(),
      runner_label: env::var("ImageOS").unwrap_or_else(|_| "ubuntu-24.04".into()),
      runner_os: env::consts::OS.into(),
      runner_arch: env::consts::ARCH.into(),
      cpu_count: std::thread::available_parallelism().ok().map(std::num::NonZeroUsize::get),
      memory_mib: read_memory_mib(),
      ..RunMeta::default()
    })
}

pub(super) fn read_memory_mib() -> Option<u64> {
  let text = fs::read_to_string("/proc/meminfo").ok()?;
  let kb = text
    .lines()
    .find_map(|line| line.strip_prefix("MemTotal:"))?
    .split_whitespace()
    .next()?
    .parse::<u64>()
    .ok()?;
  Some(kb / 1024)
}

fn crate_roots(metadata: &Value) -> Result<Vec<(String, PathBuf)>> {
  let packages = metadata["packages"].as_array().ok_or("missing packages")?;
  let mut roots = Vec::with_capacity(packages.len());
  for package in packages {
    let name = package["name"].as_str().ok_or("missing name")?.to_owned();
    let manifest = package["manifest_path"].as_str().ok_or("missing manifest_path")?;
    let src = Path::new(manifest).parent().ok_or("missing manifest parent")?.join("src");
    roots.push((name, src));
  }
  roots.sort_by_key(|a| std::cmp::Reverse(a.1.as_os_str().len()));
  Ok(roots)
}

fn percentage(covered: usize, executable: usize) -> f64 {
  if executable == 0 {
    0.0
  } else {
    covered as f64 * 100.0 / executable as f64
  }
}

fn format_duration(meta: &RunMeta, collect_seconds: u64) -> String {
  match (meta.build_seconds, meta.test_seconds) {
    | (Some(build), Some(test)) => {
      let total = build.saturating_add(test).saturating_add(collect_seconds);
      format!("build {build}s, test {test}s, collect {collect_seconds}s (total {total}s)")
    },
    | _ => format!("collect {collect_seconds}s"),
  }
}

fn format_resources(meta: &RunMeta) -> String {
  let cpus = meta.cpu_count.map_or_else(|| "n/a".into(), |c| format!("{c} vCPU"));
  let mem = meta.memory_mib.map_or_else(|| "n/a".into(), |m| format!("{m} MiB RAM"));
  format!("`{}` ({}/{}, {}, {})", meta.runner_label, meta.runner_os, meta.runner_arch, cpus, mem)
}

fn relative_display(file: &str, workspace_root: &Path) -> String {
  Path::new(file)
    .strip_prefix(workspace_root)
    .map_or_else(|_| file.to_owned(), |rel| rel.display().to_string())
}

fn compute_breakdowns(lines: &Coverage, metadata: &Value, workspace_root: &Path) -> Result<Breakdown> {
  let roots = crate_roots(metadata)?;
  let mut by_crate = BTreeMap::<String, CrateStats>::new();
  let mut files = Vec::new();
  let mut total_covered = 0usize;
  let mut total_executable = 0usize;

  for (file, rows) in lines {
    let executable = rows.len();
    let covered = rows.values().filter(|&&hit| hit).count();
    let uncovered = executable.saturating_sub(covered);
    total_executable = total_executable.checked_add(executable).ok_or("executable line overflow")?;
    total_covered = total_covered.checked_add(covered).ok_or("covered line overflow")?;

    let crate_name = roots
      .iter()
      .find(|(_, src)| Path::new(file).starts_with(src))
      .map(|(name, _)| name.as_str())
      .ok_or_else(|| format!("unmapped source file {file}"))?;
    let entry = by_crate.entry(crate_name.to_owned()).or_insert(CrateStats { covered: 0, executable: 0 });
    entry.covered += covered;
    entry.executable += executable;

    if uncovered > 0 {
      files.push(FileUncovered { path: relative_display(file, workspace_root), covered, executable, uncovered });
    }
  }

  files.sort_by(|a, b| {
    b.uncovered
      .cmp(&a.uncovered)
      .then_with(|| b.executable.cmp(&a.executable))
      .then_with(|| a.path.cmp(&b.path))
  });
  files.truncate(TOP_UNCOVERED_LIMIT);

  Ok(Breakdown { by_crate, uncovered_files: files, total_covered, total_executable })
}

fn omitted_crates(metadata: &Value, by_crate: &BTreeMap<String, CrateStats>) -> Vec<(String, &'static str)> {
  let mut omitted = Vec::new();
  if let Some(packages) = metadata["packages"].as_array() {
    for package in packages {
      let Some(name) = package["name"].as_str() else {
        continue;
      };
      if by_crate.contains_key(name) {
        continue;
      }
      let reason = OMITTED_CRATES
        .iter()
        .find(|(known, _)| *known == name)
        .map_or("not instrumented in this run", |(_, reason)| *reason);
      omitted.push((name.to_owned(), reason));
    }
  }
  omitted.sort_by(|a, b| a.0.cmp(&b.0));
  omitted
}

fn write_metadata_section(md: &mut String, meta: &RunMeta, collect_seconds: u64) -> Result<()> {
  writeln!(md, "### Run metadata\n")?;
  writeln!(md, "| Field | Value |")?;
  writeln!(md, "|---|---|")?;
  writeln!(md, "| Commit | `{}` |", meta.commit)?;
  writeln!(md, "| Test selection | `{}` (workspace default features) |", meta.test_command)?;
  let tests_cell = match (meta.test_binaries, meta.tests_passed) {
    | (Some(bins), Some(passed)) => format!("{bins} binaries, {passed} tests passed"),
    | _ => "standalone collect".into(),
  };
  writeln!(md, "| Executed tests | {tests_cell} |")?;
  writeln!(md, "| Duration | {} |", format_duration(meta, collect_seconds))?;
  writeln!(md, "| Runner & resources | {} |", format_resources(meta))?;
  writeln!(
    md,
    "| Runner cost basis | GitHub-hosted standard Linux runner (`ubuntu-24.04`; free on public repos, standard Linux per-minute rate on private repos) |"
  )?;
  Ok(())
}

fn write_crate_table(
  md: &mut String,
  by_crate: &BTreeMap<String, CrateStats>,
  total_covered: usize,
  total_executable: usize,
) -> Result<()> {
  writeln!(md, "\n### Per-crate line coverage\n")?;
  writeln!(md, "| Crate | Covered lines | Executable lines | Line coverage |")?;
  writeln!(md, "|---|---:|---:|---:|")?;
  for (name, stats) in by_crate {
    writeln!(
      md,
      "| `{name}` | {} | {} | {:.2}% |",
      stats.covered,
      stats.executable,
      percentage(stats.covered, stats.executable)
    )?;
  }
  writeln!(
    md,
    "| **Total** | **{total_covered}** | **{total_executable}** | **{:.2}%** |",
    percentage(total_covered, total_executable)
  )?;
  Ok(())
}

fn write_uncovered_table(md: &mut String, uncovered_files: &[FileUncovered]) -> Result<()> {
  writeln!(md, "\n### Largest uncovered areas (top {TOP_UNCOVERED_LIMIT} files)\n")?;
  if uncovered_files.is_empty() {
    writeln!(md, "None (100% of executable lines covered).")?;
    return Ok(());
  }
  writeln!(md, "| File | Uncovered lines | Covered / Executable | Line coverage |")?;
  writeln!(md, "|---|---:|---:|---:|")?;
  for file in uncovered_files {
    writeln!(
      md,
      "| `{}` | {} | {} / {} | {:.2}% |",
      file.path,
      file.uncovered,
      file.covered,
      file.executable,
      percentage(file.covered, file.executable)
    )?;
  }
  Ok(())
}

fn write_scope_section(
  md: &mut String,
  metadata: &Value,
  by_crate: &BTreeMap<String, CrateStats>,
  exclude_regex: &str,
) -> Result<()> {
  writeln!(md, "\n### Scope, exclusions, and omitted crates\n")?;
  writeln!(
    md,
    "- **Feature selection**: Locked workspace unit and integration tests with default features on Linux (`x86_64-unknown-linux-gnu`); doctests, benchmarks, examples, and alternate feature matrices are excluded."
  )?;
  writeln!(
    md,
    "- **`no_std` scope**: Embedded `no_std` targets (such as `thumbv7em-none-eabihf`) are checked in `ci.yml` and are not instrumented by this Linux host coverage run."
  )?;
  writeln!(
    md,
    "- **Test & generated-source exclusions**: `llvm-cov --ignore-filename-regex='{exclude_regex}'` excludes test suites, examples, benches, generated sources, `test_support`, `build.rs`, `*_test(s).rs`, `*_generated.rs`, and toolchain/dependency paths."
  )?;
  let omitted = omitted_crates(metadata, by_crate);
  if omitted.is_empty() {
    writeln!(md, "- **Omitted crates**: None.")?;
  } else {
    writeln!(md, "- **Omitted crates**:")?;
    for (name, reason) in omitted {
      writeln!(md, "  - `{name}`: {reason}")?;
    }
  }
  writeln!(
    md,
    "- **Missing instrumentation & failure handling**: Fail-closed (`coverage_domain::accept`). Missing profiles, failed or unexecuted test binaries, LLVM hash mismatches or aborts, reconciliation errors, or any in-scope crate with 0 instrumented lines withhold `llvm.info`, `html/`, and totals while preserving `diagnostics/` in `linux-coverage-evidence`."
  )?;
  Ok(())
}

pub(super) fn render_success(
  lines: &Coverage,
  metadata: &Value,
  workspace_root: &Path,
  meta: &RunMeta,
  collect_seconds: u64,
  exclude_regex: &str,
) -> Result<(String, String)> {
  let Breakdown { by_crate, uncovered_files, total_covered, total_executable } =
    compute_breakdowns(lines, metadata, workspace_root)?;
  if total_executable == 0 {
    return Err("empty line inventory".into());
  }
  let headline = format!(
    "Linux line coverage: {total_covered}/{total_executable} distinct lines ({:.2}%)",
    percentage(total_covered, total_executable)
  );
  let mut md = String::new();
  writeln!(md, "## Linux line coverage baseline\n")?;
  writeln!(md, "{headline}\n")?;
  write_metadata_section(&mut md, meta, collect_seconds)?;
  write_crate_table(&mut md, &by_crate, total_covered, total_executable)?;
  write_uncovered_table(&mut md, &uncovered_files)?;
  write_scope_section(&mut md, metadata, &by_crate, exclude_regex)?;
  Ok((headline, md))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum GateStatus {
  Passed,
  Failed,
  Incomplete,
  Skipped,
}

impl GateStatus {
  fn as_str(self) -> &'static str {
    match self {
      | Self::Passed => "passed",
      | Self::Failed => "failed",
      | Self::Incomplete => "incomplete",
      | Self::Skipped => "skipped",
    }
  }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct RunOutcomes {
  pub(super) complete:       bool,
  pub(super) merged_count:   usize,
  pub(super) exported_count: usize,
  pub(super) export_failed:  bool,
  pub(super) reconcile_ok:   bool,
  pub(super) has_lines:      bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct GateChecks {
  pub(super) inventory: GateStatus,
  pub(super) export:    GateStatus,
  pub(super) reconcile: GateStatus,
}

impl GateChecks {
  pub(super) fn from_outcomes(o: RunOutcomes) -> Self {
    let inventory = if o.complete { GateStatus::Passed } else { GateStatus::Failed };
    let export = if o.export_failed {
      GateStatus::Failed
    } else if o.merged_count == 0 {
      GateStatus::Skipped
    } else if !o.complete {
      GateStatus::Incomplete
    } else {
      GateStatus::Passed
    };
    let reconcile = if o.exported_count == 0 {
      GateStatus::Skipped
    } else if !o.reconcile_ok || !o.has_lines {
      GateStatus::Failed
    } else if !o.complete || o.export_failed {
      GateStatus::Incomplete
    } else {
      GateStatus::Passed
    };
    Self { inventory, export, reconcile }
  }
}

fn is_profile_mapping_line(line: &str) -> bool {
  let mut parts = line.split('\t');
  matches!(
    (parts.next(), parts.next(), parts.next(), parts.next()),
    (Some(id), Some(binary), Some(profile), None)
      if !id.is_empty() && id.bytes().all(|b| b.is_ascii_hexdigit()) && !binary.is_empty() && !profile.is_empty()
  )
}

fn is_tool_version_line(line: &str) -> bool {
  line.starts_with(char::is_whitespace)
    || line.starts_with("rustc ")
    || line.starts_with("binary: ")
    || line.starts_with("commit-hash: ")
    || line.starts_with("commit-date: ")
    || line.starts_with("host: ")
    || line.starts_with("release: ")
    || line.starts_with("LLVM version:")
    || line.starts_with("LLVM (")
}

fn is_ok_status_line(line: &str) -> bool {
  line
    .strip_suffix(" exit status: 0 mismatches=0")
    .is_some_and(|label| !label.is_empty() && !label.contains(char::is_whitespace))
}

fn collect_failure_notes(diagnostics_dir: &Path) -> Vec<String> {
  let mut notes = Vec::new();
  if let Ok(log) = fs::read_to_string(diagnostics_dir.join("inventory.log")) {
    for line in log.lines().filter(|l| !l.trim().is_empty()) {
      if !is_profile_mapping_line(line) && !is_tool_version_line(line) {
        notes.push(line.to_owned());
      }
    }
  }
  if let Ok(entries) = fs::read_dir(diagnostics_dir) {
    let mut dirs: Vec<_> = entries.flatten().map(|e| e.path()).filter(|p| p.is_dir()).collect();
    dirs.sort();
    for dir in dirs {
      let id = dir.file_name().and_then(|n| n.to_str()).unwrap_or("unknown");
      if let Ok(reconcile_log) = fs::read_to_string(dir.join("reconciliation.log")) {
        if let Some(first) = reconcile_log.lines().find(|l| !l.trim().is_empty()) {
          notes.push(format!("{id}: reconciliation: {first}"));
        }
      }
      if let Ok(status) = fs::read_to_string(dir.join("status")) {
        for line in status.lines().filter(|l| !l.trim().is_empty() && !is_ok_status_line(l)) {
          notes.push(format!("{id}: {line}"));
        }
      }
    }
  }
  notes.truncate(MAX_FAILURE_DIAGNOSTICS);
  notes
}

pub(super) fn render_failure(outcomes: RunOutcomes, diagnostics_dir: &Path) -> Result<String> {
  let checks = GateChecks::from_outcomes(outcomes);
  let mut md = String::new();
  writeln!(md, "## Linux line coverage baseline (FAILED)\n")?;
  writeln!(md, "Coverage artifacts (`llvm.info`, `html/`) and totals were withheld because verification failed.\n")?;
  writeln!(md, "| Gate check | Status |")?;
  writeln!(md, "|---|---|")?;
  writeln!(md, "| Profile inventory complete | `{}` |", checks.inventory.as_str())?;
  writeln!(md, "| Per-object LLVM export | `{}` |", checks.export.as_str())?;
  writeln!(md, "| Reconciliation & workspace scope | `{}` |", checks.reconcile.as_str())?;

  let notes = collect_failure_notes(diagnostics_dir);
  if !notes.is_empty() {
    writeln!(md, "\n### Diagnostics\n")?;
    for note in notes {
      writeln!(md, "- `{note}`")?;
    }
  }
  writeln!(md, "\nInspect the `linux-coverage-evidence` artifact for full per-object logs.")?;
  Ok(md)
}

pub(super) fn write_failure(outcomes: RunOutcomes) -> Result<()> {
  let md = render_failure(outcomes, Path::new("diagnostics"))?;
  fs::write("diagnostics/summary.txt", &md)?;
  if let Some(path) = env::var_os("GITHUB_STEP_SUMMARY") {
    let mut file = fs::OpenOptions::new().append(true).create(true).open(path)?;
    write!(file, "{md}")?;
  }
  Ok(())
}
