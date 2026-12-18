// SPDX-License-Identifier: Apache-2.0
//! `xtask quint-shards`: the balance report of a split by measured weights (#1065).
//!
//! The weights come from a file (`--input`) or stdin, one `<name> <ms>` per
//! line. With `--fixtures-log` only the `[fixture] <name>: <ms>ms` lines of
//! `scripts/quint_run_fixtures.py` are read and every other line is skipped,
//! so a CI log can be piped in as is. The budget defaults to the balanced
//! share. The report is informational: it exits 0 whatever it finds, and fails
//! only on bad arguments or input.
use quint_shards_domain::domain::{
  balanced_share, effective_shards, is_outlier, max_weight, outlier_count, over_sharded, total_weight, wall_floor,
};
use std::{
  fs,
  io::{self, Read},
};

const USAGE: &str =
  "usage: xtask quint-shards --shards <n> --workers <n> [--budget-ms <ms>] [--input <file>] [--fixtures-log]";
const FIXTURE_MARK: &str = "[fixture] ";

struct Options {
  shards: u64,
  workers: u64,
  budget_ms: Option<u64>,
  input: Option<String>,
  fixtures_log: bool,
}

struct Item {
  name: String,
  weight_ms: u64,
}

fn positive(flag: &str, raw: &str) -> Result<u64, String> {
  match raw.parse::<u64>() {
    | Ok(0) | Err(_) => Err(format!("{flag} must be a positive integer, got {raw:?}")),
    | Ok(value) => Ok(value),
  }
}

fn parse_options(args: &[String]) -> Result<Options, String> {
  let (mut shards, mut workers, mut budget_ms, mut input, mut fixtures_log) = (None, None, None, None, false);
  let mut rest = args.iter();
  while let Some(flag) = rest.next() {
    if flag == "--fixtures-log" {
      fixtures_log = true;
      continue;
    }
    let value = rest.next().ok_or_else(|| format!("{flag} needs a value\n{USAGE}"))?;
    match flag.as_str() {
      | "--shards" => shards = Some(positive(flag, value)?),
      | "--workers" => workers = Some(positive(flag, value)?),
      | "--budget-ms" => {
        budget_ms = Some(value.parse::<u64>().map_err(|_| format!("--budget-ms must be an integer, got {value:?}"))?)
      },
      | "--input" => input = Some(value.clone()),
      | _ => return Err(format!("unknown argument {flag}\n{USAGE}")),
    }
  }
  Ok(Options {
    shards: shards.ok_or_else(|| format!("--shards is required\n{USAGE}"))?,
    workers: workers.ok_or_else(|| format!("--workers is required\n{USAGE}"))?,
    budget_ms,
    input,
    fixtures_log,
  })
}

fn weight(raw: &str, line: usize) -> Result<u64, String> {
  raw.parse::<u64>().map_err(|_| format!("line {line}: {raw:?} is not a weight in milliseconds"))
}

/// One `[fixture] <name>: <ms>ms (<s>s)` line of `scripts/quint_run_fixtures.py`.
fn fixture_item(text: &str, line: usize) -> Result<Item, String> {
  let (name, rest) =
    text.split_once(": ").ok_or_else(|| format!("line {line}: expected `[fixture] <name>: <ms>ms`, got {text:?}"))?;
  let ms = rest.split_once("ms").map(|(ms, _)| ms).ok_or_else(|| format!("line {line}: no `ms` in {text:?}"))?;
  Ok(Item { name: name.to_string(), weight_ms: weight(ms, line)? })
}

fn parse_items(text: &str, fixtures_log: bool) -> Result<Vec<Item>, String> {
  let mut items = Vec::new();
  for (index, raw) in text.lines().enumerate() {
    let line = index + 1;
    if fixtures_log {
      if let Some((_, fixture)) = raw.split_once(FIXTURE_MARK) {
        items.push(fixture_item(fixture, line)?);
      }
      continue;
    }
    let fields: Vec<&str> = raw.split_whitespace().collect();
    match fields.as_slice() {
      | [] => {},
      | [name, ms] => items.push(Item { name: (*name).to_string(), weight_ms: weight(ms, line)? }),
      | _ => return Err(format!("line {line}: expected `<name> <ms>`, got {raw:?}")),
    }
  }
  Ok(items)
}

fn report(items: &[Item], options: &Options) -> String {
  let weights: Vec<u64> = items.iter().map(|item| item.weight_ms).collect();
  let (shards, workers) = (options.shards, options.workers);
  let share = balanced_share(&weights, shards, workers);
  let budget = options.budget_ms.unwrap_or(share);
  let mut lines = vec![
    format!("items={}", items.len()),
    format!("shards={shards}"),
    format!("workers={workers}"),
    format!("total_ms={}", total_weight(&weights)),
    format!("w_max_ms={}", max_weight(&weights)),
    format!("share_ms={share}"),
    format!("budget_ms={budget}"),
    format!("floor_ms={}", wall_floor(&weights, shards, workers)),
    format!("k_eff={}", effective_shards(&weights, workers)),
    format!("over_sharded={}", over_sharded(&weights, shards, workers)),
    format!("outliers={}", outlier_count(&weights, budget)),
  ];
  lines.extend(
    items
      .iter()
      .filter(|item| is_outlier(item.weight_ms, budget))
      .map(|item| format!("outlier={} {}", item.weight_ms, item.name)),
  );
  lines.join("\n") + "\n"
}

pub fn execute(args: &[String]) -> Result<(), String> {
  let options = parse_options(args)?;
  let text = match &options.input {
    | Some(path) => fs::read_to_string(path).map_err(|e| format!("{path}: {e}"))?,
    | None => {
      let mut text = String::new();
      io::stdin().read_to_string(&mut text).map_err(|e| format!("stdin: {e}"))?;
      text
    },
  };
  let items = parse_items(&text, options.fixtures_log)?;
  print!("{}", report(&items, &options));
  Ok(())
}
