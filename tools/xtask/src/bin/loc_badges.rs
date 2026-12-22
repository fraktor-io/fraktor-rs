// SPDX-License-Identifier: Apache-2.0
//! Renders the Shields.io endpoint badges from `tokei --output json` (#937).
//!
//! Usage: `loc-badges <tokei.json> <output-dir>`. Writes `loc.json` (`Total.code`) and
//! `loc-rust.json` (Rust product code), then prints a Markdown breakdown for the job summary.
//! Any malformed input exits 1 before either file is written.
use loc_badges_domain::{abbreviate, category, step, Category, Scale, Scope, Segment};
use serde_json::{Map, Value};
use std::{
  env, fs,
  io::{ErrorKind, Write},
  path::Path,
  process::ExitCode,
};
use workflow_verify::workspace_crates::{find_crate_for_path, load_product_crates, WorkspaceCrate};

/// Indexed by `Category as usize`.
const LABELS: [&str; 7] = [
  "Rust product code (badge)",
  "Excluded: testkit crates",
  "Excluded: tests",
  "Excluded: examples",
  "Excluded: benchmarks",
  "Excluded: tooling",
  "Excluded: other",
];

fn segment(name: &str) -> Segment {
  match name {
    | "crates" => Segment::Crates,
    | "src" => Segment::Src,
    | "tests" => Segment::Tests,
    | "examples" => Segment::Examples,
    | "benches" | "benchmarks" => Segment::Benches,
    | "tools" => Segment::Tools,
    | _ if name.contains("-testkit") => Segment::Testkit,
    | _ if name == "tests.rs"
      || ["_test.rs", "_tests.rs", "_spec.rs", "_test", "_tests"].iter().any(|end| name.ends_with(end)) =>
    {
      Segment::TestModule
    },
    | _ => Segment::Other,
  }
}

fn classify(path: &str, crates: &[WorkspaceCrate]) -> Result<Category, String> {
  let stripped = path.strip_prefix("./").unwrap_or(path);
  let normalized = if stripped.starts_with("crates/") {
    let Some((krate, rest)) = find_crate_for_path(crates, stripped) else {
      return Err(format!("path under crates/ does not belong to any workspace crate: {path}"));
    };
    format!("crates/{}/{rest}", krate.name)
  } else {
    stripped.to_owned()
  };
  Ok(category(normalized.split('/').map(segment).fold(Scope::Root, step)))
}

fn message(count: u64) -> String {
  let rounded = abbreviate(count);
  match rounded.scale {
    | Scale::One => rounded.whole.to_string(),
    | Scale::Thousand => format!("{}k", rounded.whole),
    | Scale::Million if rounded.tenth == 0 => format!("{}M", rounded.whole),
    | Scale::Million => format!("{}.{}M", rounded.whole, rounded.tenth),
  }
}

fn badge(label: &str, count: u64, color: &str) -> String {
  let fields = [("color", color), ("label", label), ("message", &message(count))];
  let body: Vec<_> = fields.iter().map(|(key, value)| format!("\"{key}\": {}", Value::from(*value))).collect();
  format!("{{{}, \"schemaVersion\": 1}}\n", body.join(", "))
}

fn code(report: &Map<String, Value>, language: &str) -> Result<u64, String> {
  let entry =
    report.get(language).and_then(Value::as_object).ok_or(format!("tokei report has no {language} object"))?;
  entry.get("code").and_then(Value::as_u64).ok_or(format!(
    "{language}.code must be a non-negative integer, got {}",
    entry.get("code").map_or("nothing".to_owned(), Value::to_string)
  ))
}

/// Files and code lines per category, indexed like `LABELS`.
fn tally(rust: &Value, crates: &[WorkspaceCrate]) -> Result<[(u64, u64); 7], String> {
  let reports = rust.get("reports").and_then(Value::as_array).ok_or("Rust.reports must be an array")?;
  let mut rows = [(0u64, 0u64); 7];
  for (index, report) in reports.iter().enumerate() {
    let name = report.get("name").and_then(Value::as_str);
    let lines = report.pointer("/stats/code").and_then(Value::as_u64);
    let (Some(name), Some(lines)) = (name, lines) else {
      return Err(format!("Rust.reports[{index}] needs a string name and a non-negative stats.code"));
    };
    let row = &mut rows[classify(name, crates)? as usize];
    row.0 += 1;
    row.1 = row.1.checked_add(lines).ok_or("Rust code sum overflows u64")?;
  }
  Ok(rows)
}

fn render(source: &Path, out: &Path) -> Result<String, String> {
  if out.exists() && !out.is_dir() {
    return Err(format!("{} is not a directory", out.display()));
  }
  let text = fs::read_to_string(source).map_err(|err| match err.kind() {
    | ErrorKind::InvalidData => format!("{} is not UTF-8", source.display()),
    | _ => format!("cannot read {}: {err}", source.display()),
  })?;
  let report: Value =
    serde_json::from_str(&text).map_err(|err| format!("{} is not valid JSON: {err}", source.display()))?;
  let report = report.as_object().ok_or("tokei report top level must be an object")?;
  let total = code(report, "Total")?;
  let rust = code(report, "Rust")?;
  let root = env::current_dir().map_err(|err| format!("cannot read current directory: {err}"))?;
  let crates = load_product_crates(&root)?;
  let rows = tally(&report["Rust"], &crates)?;
  let classified =
    rows.iter().try_fold(0u64, |sum, row| sum.checked_add(row.1)).ok_or("Rust code sum overflows u64")?;
  if classified != rust {
    return Err(format!("Rust.code is {rust} but its reports sum to {classified}"));
  }
  let product = rows[Category::Product as usize].1;
  fs::create_dir_all(out).map_err(|err| format!("cannot create {}: {err}", out.display()))?;
  fs::write(out.join("loc.json"), badge("lines of code", total, "blue")).map_err(|err| err.to_string())?;
  fs::write(out.join("loc-rust.json"), badge("Rust lines of product code", product, "orange"))
    .map_err(|err| err.to_string())?;
  let files: u64 = rows.iter().map(|row| row.0).sum();
  let mut summary = String::from("## LOC badges\n\n| Scope | Files | Code |\n|---|---:|---:|\n");
  summary += &format!("| Total (all languages) | | {total} |\n| Rust (all files) | {files} | {rust} |\n");
  for (label, (count, lines)) in LABELS.iter().zip(rows) {
    summary += &format!("| {label} | {count} | {lines} |\n");
  }
  summary += &format!(
    "\nBadges: `loc.json` shows `{}` (lines of code), `loc-rust.json` shows `{}` (Rust lines of product code).\n",
    message(total),
    message(product)
  );
  Ok(summary)
}

fn main() -> ExitCode {
  let args: Vec<_> = env::args_os().skip(1).collect();
  let [source, out] = args.as_slice() else {
    eprintln!("usage: loc-badges <tokei.json> <output-dir>");
    return ExitCode::from(2);
  };
  match render(Path::new(source), Path::new(out)) {
    | Ok(summary) => {
      match env::var("GITHUB_STEP_SUMMARY") {
        | Ok(path) if !path.is_empty() => {
          let result = fs::OpenOptions::new()
            .append(true)
            .create(true)
            .open(&path)
            .and_then(|mut file| file.write_all(summary.as_bytes()));
          if let Err(err) = result {
            eprintln!("loc-badges: cannot write {path}: {err}");
            return ExitCode::FAILURE;
          }
        },
        | _ => (),
      }
      print!("{summary}");
      ExitCode::SUCCESS
    },
    | Err(err) => {
      eprintln!("loc-badges: {err}");
      ExitCode::FAILURE
    },
  }
}
