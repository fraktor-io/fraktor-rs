//! Reads case lines on stdin and prints the verdicts of the domain model, one
//! line per input line, in the format `differential.py` compares.
//!
//! `node <case line>` prints `rollup=<codes> ignored=<n> done=<0|1> counts=<codes>`.
//! `goal <done><lineage_ok> ...` (each member as two digits) prints `complete=<0|1>`.

use std::io::{self, BufRead, Write};

use ledger_domain::{
  adaptor,
  domain::{is_done, CountProblems, GoalTally, RollupProblems},
};

fn main() -> Result<(), String> {
  let stdin = io::stdin();
  let mut out = io::BufWriter::new(io::stdout());
  for line in stdin.lock().lines() {
    let line = line.map_err(|e| e.to_string())?;
    let verdict = if let Some(rest) = line.strip_prefix("node ") {
      node_verdict(rest)?
    } else if let Some(rest) = line.strip_prefix("goal") {
      goal_verdict(rest)?
    } else {
      return Err(format!("unknown line {line}"));
    };
    writeln!(out, "{verdict}").map_err(|e| e.to_string())?;
  }
  out.flush().map_err(|e| e.to_string())
}

fn node_verdict(rest: &str) -> Result<String, String> {
  let parsed = adaptor::parse(rest)?;
  let rollup = RollupProblems::of(parsed.node);
  let done = is_done(parsed.node);
  let ignored = parsed.node.ignored_green_tests();
  let counts = CountProblems::of(parsed.node, parsed.computed, parsed.unstarted);
  Ok(format!(
    "rollup={} ignored={ignored} done={} counts={}",
    rollup_codes(rollup),
    u8::from(done),
    count_codes(counts)
  ))
}

fn goal_verdict(rest: &str) -> Result<String, String> {
  let mut tally = GoalTally::start();
  for member in rest.split_whitespace() {
    let bytes = member.as_bytes();
    if bytes.len() != 2 {
      return Err(format!("goal member {member}"));
    }
    tally = tally.add(bytes[0] == b'1', bytes[1] == b'1');
  }
  Ok(format!("complete={}", u8::from(tally.is_complete())))
}

fn codes(flags: &[(&str, u32)]) -> String {
  let mut out: Vec<String> = flags.iter().filter(|(_, n)| *n > 0).map(|(c, n)| format!("{c}*{n}")).collect();
  out.sort();
  if out.is_empty() {
    "-".to_string()
  } else {
    out.join(",")
  }
}

fn rollup_codes(p: RollupProblems) -> String {
  let b = u32::from;
  codes(&[
    ("triage_not_mapping", b(p.triage_not_mapping)),
    ("cases_not_mapping", b(p.cases_not_mapping)),
    ("triage_kind", b(p.triage_kind_not_not_built)),
    ("triage_reason", b(p.triage_reason_blank)),
    ("not_built_empty", b(p.not_built_empty)),
    ("ported_not_zero", b(p.ported_not_zero)),
    ("passing_not_zero", b(p.passing_not_zero)),
    ("total_not_positive", b(p.total_not_positive)),
    ("total_differs_from_records", b(p.total_differs_from_records)),
    ("excluded_on_not_built", b(p.excluded_on_not_built_node)),
    ("not_built_not_list", b(p.not_built_not_list)),
    ("invalid_not_built", p.invalid_not_built),
    ("not_built_duplicate", b(p.not_built_duplicate)),
    ("excluded_not_list", b(p.excluded_not_list)),
    ("unapproved_excluded", p.unapproved_excluded),
    ("excluded_duplicate", b(p.excluded_duplicate)),
    ("cross_duplicate", b(p.cross_duplicate)),
    ("negative", b(p.negative_counts)),
    ("ported_passing", b(p.ported_differs_from_passing)),
    ("sum_mismatch", b(p.sum_mismatch)),
    ("not_integers", b(p.counts_not_integers)),
  ])
}

fn count_codes(p: CountProblems) -> String {
  let b = u32::from;
  codes(&[
    ("total_type", b(p.total_not_integer)),
    ("ported_type", b(p.ported_not_integer)),
    ("passing_type", b(p.passing_not_integer)),
    ("negative", b(p.negative_counts)),
    ("ported_required", b(p.ported_required)),
    ("ported_equation", b(p.ported_differs_from_equation)),
    ("ported_over_total", b(p.ported_exceeds_total)),
    ("passing_over_ported", b(p.passing_exceeds_ported)),
    ("green_ints", b(p.green_needs_integers)),
    ("green_passing", b(p.green_passing_differs)),
    ("excluded_unapproved", b(p.excluded_unapproved)),
    ("not_built_unapproved", b(p.not_built_unapproved)),
    ("green_sum", b(p.green_sum_mismatch)),
    ("below_carried", b(p.ported_below_carried)),
    ("green_ignored", b(p.green_ignored_tests)),
  ])
}
