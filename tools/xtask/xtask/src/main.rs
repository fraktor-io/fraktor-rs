// SPDX-License-Identifier: Apache-2.0
use std::{
  env,
  io::{self, Read},
  process::{self, Command, ExitCode},
  str::from_utf8,
};
mod cargo_mutants;
mod check;
mod check_workflows;
mod claude_review;
mod crate_boundary;
mod domain_primitives;
mod envelope;
mod fsm_timer_scan;
mod heavy_dispatch;
mod ledger_scala_cases;
mod mbt_fidelity;
mod mbt_manifest;
mod mbt_negative;
mod md_links;
mod merge_group_gate;
mod merge_group_scope;
mod non_xtask_report;
mod protection_pin;
mod quint_fixtures;
mod quint_net;
mod quint_shards;
mod scope_select;
mod script_tree;
mod spec_kind;
mod tools_check;
mod trace_read;
mod veil;
mod wasm;
mod wasm32_check;
mod workflow_route;
mod xtask_tests;
use xtask_domain::selection::{select, Change};

fn oid(s: &str) -> bool {
  s.len() == 40 && s.bytes().all(|x| x.is_ascii_hexdigit()) && !s.bytes().all(|x| x == b'0')
}

fn read_diff(event: &str, base: &str, head: &str, source: Option<&str>) -> Option<Vec<u8>> {
  if !oid(base) || !oid(head) || base == head {
    return None;
  }
  if event == "pull_request" {
    let p = Command::new("git").args(["--no-replace-objects", "rev-list", "--parents", "-1", head]).output().ok()?;
    let fields: Vec<_> = from_utf8(&p.stdout).ok()?.split_whitespace().collect();
    if !p.status.success()
      || fields.len() != 3
      || fields[1] != base
      || fields[0] != head
      || Some(fields[2]) != source
      || fields[2] == base
    {
      return None;
    }
  } else {
    if source.is_some() {
      return None;
    }
    let history = Command::new("git")
      .args(["--no-replace-objects", "rev-list", "--first-parent", "--skip=1", head])
      .output()
      .ok()?;
    if !history.status.success() || !from_utf8(&history.stdout).ok()?.lines().any(|s| s == base) {
      return None;
    }
  }
  let out = Command::new("git")
    .args([
      "--no-replace-objects",
      "diff",
      "--no-ext-diff",
      "--no-textconv",
      "--ignore-submodules=none",
      "--raw",
      "--no-abbrev",
      "-z",
      "--no-renames",
      base,
      head,
      "--",
    ])
    .output()
    .ok()?;
  out.status.success().then_some(out.stdout)
}

fn parse(raw: &str) -> Option<Vec<Change<'_>>> {
  let mut fields = raw.strip_suffix('\0')?.split('\0');
  let mut changes = vec![];
  while let Some(header) = fields.next() {
    let cols: Vec<_> = header.strip_prefix(':')?.split(' ').collect();
    let [old, new, before, blob, op] = cols.as_slice() else {
      return None;
    };
    let zero = "0000000000000000000000000000000000000000";
    let valid = match *op {
      | "A" => *old == "000000" && *before == zero && oid(blob),
      | "D" => *new == "000000" && *blob == zero && oid(before),
      | "M" | "T" => oid(before) && oid(blob),
      | _ => false,
    };
    if !valid {
      return None;
    }
    if ![old, new].iter().all(|m| matches!(**m, "000000" | "100644" | "100755" | "120000" | "160000")) {
      return None;
    }
    if (*op != "A" && *old == "000000") || (*op != "D" && *new == "000000") {
      return None;
    }
    let file = |m: &str| matches!(m, "100644" | "100755");
    let regular = file(new) && (*op == "A" || (*op == "M" && file(old)));
    changes.push(Change { path: fields.next()?, blob, regular, added: *op == "A", before });
  }
  Some(changes)
}

fn run() -> Option<()> {
  let args: Vec<_> = env::args().skip(1).collect();
  if args.first().is_some_and(|s| s == "check-workflows") {
    return check_workflows::run(&args).map_err(|e| eprintln!("{e}")).ok();
  }
  // One error line on failure, without the generic message below (#1269).
  if args.first().is_some_and(|s| s == "cargo-mutants") {
    if let Err(e) = cargo_mutants::execute(&args[1..]) {
      eprintln!("{e}");
      process::exit(1);
    }
    return Some(());
  }
  if matches!(args.first().map(String::as_str), Some("protection-pin")) {
    if let Err(e) = protection_pin::execute(&args[1..]) {
      eprintln!("{e}");
      process::exit(1);
    }
    return Some(());
  }
  if matches!(args.as_slice(), [command] if command == "md-links") {
    if let Err(e) = md_links::run() {
      eprintln!("{e}");
      process::exit(1);
    }
    return Some(());
  }
  if matches!(args.first().map(String::as_str), Some("ledger-scala-cases")) {
    return ledger_scala_cases::execute(&args[1..]).map_err(|e| eprintln!("{e}")).ok();
  }
  if matches!(args.first().map(String::as_str), Some("veil")) {
    veil::execute(&args[1..]);
    return Some(());
  }
  if matches!(args.first().map(String::as_str), Some("domain-primitives")) {
    domain_primitives::execute(&args[1..]);
    return Some(());
  }
  if matches!(args.first().map(String::as_str), Some("wasm")) {
    wasm::execute(&args[1..]);
    return Some(());
  }
  if matches!(args.first().map(String::as_str), Some("wasm32-check")) {
    wasm32_check::execute(&args[1..]);
    return Some(());
  }
  if matches!(args.first().map(String::as_str), Some("spec-kind")) {
    if let Err(e) = spec_kind::execute(&args[1..]) {
      eprintln!("{e}");
      process::exit(1);
    }
    return Some(());
  }
  if matches!(args.first().map(String::as_str), Some("crate-boundary")) {
    return crate_boundary::execute(&args[1..]).map_err(|e| eprintln!("{e}")).ok();
  }
  if matches!(args.first().map(String::as_str), Some("trace-read")) {
    return trace_read::execute(&args[1..]).map_err(|e| eprintln!("{e}")).ok();
  }
  if matches!(args.first().map(String::as_str), Some("mbt-fidelity")) {
    return mbt_fidelity::execute(&args).map_err(|e| eprintln!("{e}")).ok();
  }
  if matches!(args.first().map(String::as_str), Some("mbt-manifest")) {
    return mbt_manifest::execute(&args).map_err(|e| eprintln!("{e}")).ok();
  }
  if matches!(args.first().map(String::as_str), Some("mbt-negative")) {
    return mbt_negative::execute(&args).map_err(|e| eprintln!("{e}")).ok();
  }
  if matches!(args.first().map(String::as_str), Some("quint-shards")) {
    return quint_shards::execute(&args[1..]).map_err(|e| eprintln!("{e}")).ok();
  }
  if matches!(args.first().map(String::as_str), Some("claude-review")) {
    return claude_review::execute(&args[1..]).map_err(|e| eprintln!("{e}")).ok();
  }
  if matches!(args.first().map(String::as_str), Some("quint-net")) {
    return quint_net::execute(&args[1..]).map_err(|e| eprintln!("{e}")).ok();
  }
  if matches!(args.first().map(String::as_str), Some("heavy-due")) {
    return heavy_dispatch::execute(&args[1..]).map_err(|e| eprintln!("{e}")).ok();
  }
  if matches!(args.first().map(String::as_str), Some("workflow-route")) {
    return workflow_route::execute(&args[1..]).map_err(|e| eprintln!("{e}")).ok();
  }
  if matches!(args.first().map(String::as_str), Some("merge-group-gate")) {
    return merge_group_gate::execute(&args).map_err(|e| eprintln!("{e}")).ok();
  }
  if matches!(args.first().map(String::as_str), Some("merge-group-scope")) {
    return merge_group_scope::execute(&args[1..]).map_err(|e| eprintln!("{e}")).ok();
  }
  if matches!(
    args.first().map(String::as_str),
    Some("check-inventory" | "check-run" | "check-verify" | "install-nextest")
  ) {
    return check::execute(&args).map_err(|e| eprintln!("{e}")).ok();
  }
  if args.first().is_some_and(|s| s == "xtask-tests") {
    if xtask_tests::execute(&args[1..]) != 0 {
      process::exit(1);
    }
    return Some(());
  }
  if args.first().is_some_and(|s| s == "scope-select") {
    if scope_select::execute(&args[1..]) != 0 {
      process::exit(1);
    }
    return Some(());
  }
  if args.first().is_some_and(|s| s == "check-tools-needed") {
    return tools_check::execute(&args[1..]).map_err(|e| eprintln!("{e}")).ok();
  }
  if let [mode, rev] = args.as_slice() {
    if mode == "inventory" {
      return envelope::snapshot(rev);
    }
  }
  let [mode, event, rest @ ..] = args.as_slice() else {
    return None;
  };
  if !matches!(event.as_str(), "pull_request" | "merge_group") {
    return None;
  }
  let summary = match (mode.as_str(), rest) {
    | ("shadow", []) => {
      let mut raw = vec![];
      io::stdin().read_to_end(&mut raw).ok()?;
      let p = select(&parse(from_utf8(&raw).ok()?)?)?;
      format!("{} {}", p.route, p.summary())
    },
    | ("trees" | "compare", [base, head]) => envelope::evaluate(mode, event, base, head)?,
    | _ => return None,
  };
  println!("{summary}");
  Some(())
}

fn main() -> ExitCode {
  let args: Vec<_> = env::args().skip(1).collect();
  if args.first().is_some_and(|s| s == "non-xtask-report") {
    return non_xtask_report::execute(&args[1..]);
  }
  if args.first().is_some_and(|s| s == "quint-fixtures") {
    return quint_fixtures::execute(&args[1..]);
  }
  if args.first().is_some_and(|s| s == "fsm-timer-scan-coverage") {
    return fsm_timer_scan::main(&args[1..]);
  }
  if run().is_some() {
    ExitCode::SUCCESS
  } else {
    eprintln!("invalid diff or incomplete verification");
    ExitCode::FAILURE
  }
}
