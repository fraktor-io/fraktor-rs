// SPDX-License-Identifier: Apache-2.0
//! Render the shields.io line-coverage badge from the verified `llvm.info`.
//!
//! Usage: `coverage-badge --lcov <llvm.info> --out <coverage.json>`. Prints a Markdown summary
//! to stdout. Any rejected input exits 1, and a usage error exits 2, without writing `--out`.

use std::{collections::BTreeSet, env, fs, process::ExitCode};

use coverage_badge_domain::{color, tenths, Color, Rejection};

/// Line totals summed over every `SF` record.
struct Totals {
  lines:   u64,
  covered: u64,
}

/// The `DA` lines and `LF`/`LH` headers of the record being read.
#[derive(Default)]
struct Record {
  lines: BTreeSet<u64>,
  hits:  u64,
  found: Option<u64>,
  hit:   Option<u64>,
}

fn main() -> ExitCode {
  let args: Vec<String> = env::args().skip(1).collect();
  let (lcov, out) = match args.as_slice() {
    | [a, lcov, b, out] if a == "--lcov" && b == "--out" => (lcov, out),
    | [a, out, b, lcov] if a == "--out" && b == "--lcov" => (lcov, out),
    | _ => {
      eprintln!("coverage-badge: usage: coverage-badge --lcov <llvm.info> --out <coverage.json>");
      return ExitCode::from(2);
    },
  };
  match render(lcov) {
    | Ok((badge, summary)) => match fs::write(out, badge) {
      | Ok(()) => {
        print!("{summary}");
        ExitCode::SUCCESS
      },
      | Err(err) => {
        eprintln!("coverage-badge: cannot write {out}: {err}");
        ExitCode::from(1)
      },
    },
    | Err(reason) => {
      eprintln!("coverage-badge: {reason}");
      ExitCode::from(1)
    },
  }
}

/// Returns the badge JSON and the Markdown summary, or why the input cannot be published.
fn render(path: &str) -> Result<(String, String), String> {
  let text = fs::read_to_string(path).map_err(|err| format!("cannot read {path}: {err}"))?;
  if text.is_empty() {
    return Err(format!("{path} is empty"));
  }
  let totals = parse(&text)?;
  let rounded = tenths(totals.covered, totals.lines).map_err(|rejection| match rejection {
    | Rejection::NoLines => "LF total is 0".to_string(),
    | Rejection::CoveredExceedsTotal => format!("LH total {} exceeds LF total {}", totals.covered, totals.lines),
    | Rejection::TooManyLines => format!("LF total {} is too large", totals.lines),
  })?;
  let percent = format!("{}.{}%", rounded / 10, rounded % 10);
  let name = color_name(color(rounded));
  let badge = serde_json::json!({ "schemaVersion": 1, "label": "coverage", "message": percent, "color": name });
  let summary = format!(
    "## Linux line coverage badge\n\n| Metric | Value |\n|---|---:|\n| Total lines (`LF`) | {} |\n| Covered lines \
     (`LH`) | {} |\n| Line coverage | {percent} |\n| Badge color | `{name}` |\n",
    totals.lines, totals.covered
  );
  Ok((format!("{badge}\n"), summary))
}

/// Accepts exactly the records the coverage collector writes: `SF`, `DA:<line>,<count>`, `LF`,
/// `LH`, `end_of_record`. Each record's `LF`/`LH` must equal its `DA` line and hit counts.
fn parse(text: &str) -> Result<Totals, String> {
  let mut totals = Totals { lines: 0, covered: 0 };
  let mut files = BTreeSet::new();
  let mut open: Option<Record> = None;
  for (index, line) in text.lines().enumerate() {
    let at = |reason: &str| format!("line {}: {reason}", index + 1);
    let (key, value) = line.split_once(':').unwrap_or((line, ""));
    match (key, open.as_mut()) {
      | ("SF", None) if !value.is_empty() => {
        if !files.insert(value) {
          return Err(at("duplicate SF record"));
        }
        open = Some(Record::default());
      },
      | ("DA", Some(record)) if record.found.is_none() => {
        let (number, count) = value.split_once(',').ok_or_else(|| at("malformed DA record"))?;
        let number = number.parse::<u64>().ok().filter(|n| *n > 0).ok_or_else(|| at("malformed DA record"))?;
        let count = count.parse::<u64>().map_err(|_| at("malformed DA record"))?;
        if !record.lines.insert(number) {
          return Err(at("duplicate DA line"));
        }
        record.hits += u64::from(count > 0);
      },
      | ("LF", Some(record)) if record.found.is_none() => {
        record.found = Some(value.parse().map_err(|_| at("malformed LF record"))?);
      },
      | ("LH", Some(record)) if record.found.is_some() && record.hit.is_none() => {
        record.hit = Some(value.parse().map_err(|_| at("malformed LH record"))?);
      },
      | ("end_of_record", Some(record)) if value.is_empty() && record.hit.is_some() => {
        let lines = record.lines.len() as u64;
        if record.found != Some(lines) || record.hit != Some(record.hits) {
          return Err(at("LF/LH disagree with DA records"));
        }
        totals.lines = totals.lines.checked_add(lines).ok_or_else(|| at("LF total overflows"))?;
        totals.covered = totals.covered.checked_add(record.hits).ok_or_else(|| at("LH total overflows"))?;
        open = None;
      },
      | _ => return Err(at("unexpected LCOV record")),
    }
  }
  if open.is_some() {
    return Err("missing end_of_record".to_string());
  }
  if files.is_empty() {
    return Err("no SF records".to_string());
  }
  Ok(totals)
}

fn color_name(tier: Color) -> &'static str {
  match tier {
    | Color::BrightGreen => "brightgreen",
    | Color::Green => "green",
    | Color::YellowGreen => "yellowgreen",
    | Color::Yellow => "yellow",
    | Color::Orange => "orange",
    | Color::Red => "red",
  }
}
