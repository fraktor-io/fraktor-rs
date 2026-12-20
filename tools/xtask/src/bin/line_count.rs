// SPDX-License-Identifier: Apache-2.0
//! Runs the pinned `tokei` binary and writes its JSON report and Markdown step summary.
//!
//! Usage: `line-count <loc.json>`. `tokei` must already be on PATH.

use std::{
  env, fs,
  io::Write,
  path::Path,
  process::{Command, ExitCode},
};

use serde_json::Value;

const EXCLUDES: [&str; 3] = ["Cargo.lock", "package-lock.json", "uv.lock"];

fn main() -> ExitCode {
  let args: Vec<_> = env::args_os().skip(1).collect();
  let [out] = args.as_slice() else {
    eprintln!("line-count: usage: line-count <loc.json>");
    return ExitCode::from(2);
  };
  match run(Path::new(out)) {
    | Ok(()) => ExitCode::SUCCESS,
    | Err(err) => {
      eprintln!("line-count: {err}");
      ExitCode::from(1)
    },
  }
}

fn run(out: &Path) -> Result<(), String> {
  let version = Command::new("tokei").arg("--version").output().map_err(|err| format!("cannot run tokei: {err}"))?;
  if !version.status.success() {
    return Err(format!("tokei --version exited with {}", version.status));
  }
  let tool = String::from_utf8(version.stdout).map_err(|_| "tokei --version output is not UTF-8".to_owned())?;
  let tool = tool.trim().to_owned();

  let mut command = Command::new("tokei");
  for exclude in EXCLUDES {
    command.args(["--exclude", exclude]);
  }
  let output = command.args(["--output", "json"]).output().map_err(|err| format!("cannot run tokei: {err}"))?;
  if !output.status.success() {
    let stderr = String::from_utf8_lossy(&output.stderr);
    return Err(format!("tokei failed: {}", stderr.trim()));
  }
  let report: Value =
    serde_json::from_slice(&output.stdout).map_err(|err| format!("tokei output is not valid JSON: {err}"))?;
  if report.get("Total").and_then(|total| total.get("code")).and_then(Value::as_u64).is_none_or(|code| code == 0) {
    return Err("tokei report has no positive Total.code".into());
  }
  let summary = summary(&report, &tool)?;
  fs::write(out, &output.stdout).map_err(|err| format!("cannot write {}: {err}", out.display()))?;
  match env::var("GITHUB_STEP_SUMMARY") {
    | Ok(path) if !path.is_empty() => {
      let mut file = fs::OpenOptions::new()
        .append(true)
        .create(true)
        .open(&path)
        .map_err(|err| format!("cannot open {path}: {err}"))?;
      file.write_all(summary.as_bytes()).map_err(|err| format!("cannot write {path}: {err}"))?;
    },
    | _ => print!("{summary}"),
  }
  Ok(())
}

struct Row {
  lang:     String,
  files:    u64,
  lines:    u64,
  code:     u64,
  comments: u64,
  blanks:   u64,
}

fn field(value: &Value, key: &str) -> u64 {
  value.get(key).and_then(Value::as_u64).unwrap_or(0)
}

fn blob_sum(value: &Value, key: &str) -> u64 {
  let mut sum = field(value, key);
  if let Some(blobs) = value.get("blobs").and_then(Value::as_object) {
    for blob in blobs.values() {
      sum += blob_sum(blob, key);
    }
  }
  sum
}

fn child_sum(language: &Value, key: &str) -> u64 {
  let Some(children) = language.get("children").and_then(Value::as_object) else { return 0 };
  let mut sum = 0;
  for entries in children.values() {
    let Some(entries) = entries.as_array() else { continue };
    for entry in entries {
      if let Some(stats) = entry.get("stats") {
        sum += blob_sum(stats, key);
      }
    }
  }
  sum
}

fn summary(report: &Value, tool: &str) -> Result<String, String> {
  let languages = report.as_object().ok_or("tokei report top level must be an object")?;
  let mut rows = Vec::new();
  for (lang, value) in languages.iter().filter(|(lang, _)| lang.as_str() != "Total") {
    let code = field(value, "code") + child_sum(value, "code");
    let comments = field(value, "comments") + child_sum(value, "comments");
    let blanks = field(value, "blanks") + child_sum(value, "blanks");
    let files = value.get("reports").and_then(Value::as_array).map_or(0, |reports| reports.len() as u64);
    rows.push(Row { lang: lang.clone(), files, lines: code + comments + blanks, code, comments, blanks });
  }
  rows.sort_by(|a, b| b.lines.cmp(&a.lines).then_with(|| a.lang.cmp(&b.lang)));
  let mut summary = String::from("## Line Count Report (`tokei`)\n\n");
  summary += &format!(
    "- Commit: `{}` (`{}`)\n",
    env::var("GITHUB_SHA").unwrap_or_default(),
    env::var("GITHUB_REF_NAME").unwrap_or_default()
  );
  summary += &format!("- Tool: `{tool}`\n");
  summary += "- Exclusions: `.gitignore`, `Cargo.lock`, `package-lock.json`, `uv.lock`\n\n";
  summary += "| Language | Files | Lines | Code | Comments | Blanks |\n";
  summary += "|---|---:|---:|---:|---:|---:|\n";
  for row in &rows {
    summary +=
      &format!("| {} | {} | {} | {} | {} | {} |\n", row.lang, row.files, row.lines, row.code, row.comments, row.blanks);
  }
  let total = |field: fn(&Row) -> u64| rows.iter().map(field).sum::<u64>();
  summary += &format!(
    "| **Total** | **{}** | **{}** | **{}** | **{}** | **{}** |\n",
    total(|row| row.files),
    total(|row| row.lines),
    total(|row| row.code),
    total(|row| row.comments),
    total(|row| row.blanks)
  );
  Ok(summary)
}
