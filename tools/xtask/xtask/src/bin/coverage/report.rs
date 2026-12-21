// SPDX-License-Identifier: Apache-2.0
#[cfg(test)]
#[path = "report_test.rs"]
mod tests;

use std::{collections::BTreeMap, env, fs, io::Write, panic, process::Command, result};

use coverage_domain::{accept, union};
use serde_json::Value;

use super::{hashes, reconcile, summary, workspace, Path, PathBuf, Result};

pub(super) type Coverage = BTreeMap<String, BTreeMap<usize, bool>>;
const EXCLUDE: &str = r"/(tests|examples|benches|generated|test_support|fraktor-remote-port|coverage-work|rustc|\.cargo|\.rustup)/|/(build|tests?|test_support|generated|.*[._-](tests?|generated))\.rs$";

fn invoke(dir: &Path, object: &Path, index: &Path, label: &str, args: &[&str]) -> Result<String> {
  let output = Command::new("llvm-cov")
    .args(args)
    .arg("--num-threads=1")
    .arg(format!("--instr-profile={}", index.display()))
    .arg(format!("--ignore-filename-regex={EXCLUDE}"))
    .arg(object)
    .output()?;
  let stderr = String::from_utf8_lossy(&output.stderr);
  fs::write(dir.join(format!("{label}.stderr")), &output.stderr)?;
  let mut mismatches = 0u64;
  for line in stderr.lines().filter(|line| line.contains("mismatched data") || line.contains("hash-mismatch:")) {
    let count = line.split_whitespace().find_map(|s| s.parse::<u64>().ok()).unwrap_or(1);
    mismatches = mismatches.saturating_add(count.max(1));
  }
  let mut status = fs::OpenOptions::new().create(true).append(true).open(dir.join("status"))?;
  writeln!(status, "{label} {} mismatches={mismatches}", output.status)?;
  if mismatches != 0 {
    if let Err(e) = hashes::compare(dir, object, index) {
      writeln!(status, "hash comparison unavailable: {e}")?;
    }
  }
  if !accept(true, true, mismatches != 0, !output.status.success()) {
    return Err(format!("failed {label} for {} ({}, {mismatches} mismatches)", object.display(), output.status).into());
  }
  Ok(String::from_utf8(output.stdout)?)
}

pub(super) fn export(dir: &Path, object: &Path, index: &Path) -> Result<result::Result<String, String>> {
  let run = |label: &str, args: &[&str]| invoke(dir, object, index, label, args);
  let raw = run("lcov", &["export", "--format=lcov"])?;
  let summary = run("summary", &["export", "--format=lcov", "--summary-only"])?;
  if raw.is_empty() && summary.is_empty() {
    let files: Value = serde_json::from_str(&run("inventory", &["export", "--format=text", "--summary-only"])?)?;
    let data = files["data"].as_array().ok_or("missing file inventory")?;
    if data.is_empty() || !data.iter().all(|unit| unit["files"].as_array().is_some_and(Vec::is_empty)) {
      return Err("empty LCOV despite mapped files".into());
    }
    fs::write(dir.join("scope"), "No in-scope mappings")?;
    return Ok(Ok(String::new()));
  }
  let out = index.with_extension("views");
  for (name, show) in [("views", true), ("functions", false)] {
    let mut flags = vec!["show", "--format=text"];
    let output = format!("--output-dir={}/{name}/text", out.display());
    flags.push(&output);
    if show {
      flags.extend(["--binary-counters", "--show-instantiations=true"])
    } else {
      // Real counts expose counters that unwinding wrapped below zero.
      flags.extend(["--show-instantiations=false", "--name-regex=.*"])
    }
    run(name, &flags)?;
  }
  let root = env::current_dir()?;
  let result = panic::catch_unwind(|| reconcile::run(&raw, &summary, &root, &out));
  let verified = match result {
    | Ok(v) => v.map_err(|e| e.to_string()),
    | Err(msg) => Err(
      msg
        .downcast_ref::<String>()
        .cloned()
        .unwrap_or_else(|| msg.downcast_ref::<&str>().unwrap_or(&"verification panic").to_string()),
    ),
  };
  fs::remove_dir_all(out)?;
  Ok(verified)
}

pub(super) fn include(lines: &mut Coverage, records: &str, src_roots: &[PathBuf]) -> Result<()> {
  if records.is_empty() {
    return Ok(());
  }
  for record in reconcile::records(records) {
    let file = reconcile::source(record);
    if !src_roots.iter().any(|root| workspace::is_in_src_root(Path::new(file), root)) {
      return Err(format!("unexpected source {file}").into());
    }
  }
  for record in reconcile::records(records) {
    let file = reconcile::source(record);
    let rows = lines.entry(file.into()).or_default();
    for da in record.lines().filter_map(|s| s.strip_prefix("DA:")) {
      let (n, hit) = reconcile::da_fields(da);
      let entry = rows.entry(n).or_default();
      *entry = union(*entry, hit);
    }
  }
  Ok(())
}

fn escape(s: &str) -> String {
  s.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;")
}

pub(super) fn write(lines: &Coverage, metadata: &Value, collect_seconds: u64) -> Result<()> {
  let workspace_root = env::current_dir()?;
  let meta = summary::load_run_meta();
  let (headline, markdown) =
    summary::render_success(lines, metadata, &workspace_root, &meta, collect_seconds, EXCLUDE)?;

  let mut lcov = fs::File::create("llvm.info")?;
  fs::create_dir("html")?;
  let mut html = fs::File::create("html/index.html")?;
  writeln!(html,"<!doctype html><meta charset=utf-8><title>Linux line coverage</title><style>mark{{background:#ffd4d4}}body{{font:14px monospace}}</style>")?;
  for (file, rows) in lines {
    let text = fs::read_to_string(file)?;
    let hits = rows.values().filter(|&&hit| hit).count();
    writeln!(lcov, "SF:{file}")?;
    writeln!(html, "<details><summary>{} {hits}/{}</summary><pre>", escape(file), rows.len())?;
    for (i, line) in text.lines().enumerate() {
      let n = i + 1;
      let escaped = escape(line);
      match rows.get(&n) {
        | Some(false) => writeln!(html, "<mark>{n:6} {escaped}</mark>")?,
        | Some(true) => writeln!(html, "{n:6} {escaped}")?,
        | None => writeln!(html, "       {escaped}")?,
      }
    }
    writeln!(html, "</pre></details>")?;
    for (n, hit) in rows {
      writeln!(lcov, "DA:{n},{}", u8::from(*hit))?;
    }
    writeln!(lcov, "LF:{}\nLH:{hits}\nend_of_record", rows.len())?;
  }
  writeln!(html, "<p>{headline}</p>")?;
  fs::write("diagnostics/summary.txt", &markdown)?;
  if let Some(path) = env::var_os("GITHUB_STEP_SUMMARY") {
    write!(fs::OpenOptions::new().append(true).create(true).open(path)?, "{markdown}")?;
  }
  Ok(())
}
