// SPDX-License-Identifier: Apache-2.0
//! `xtask mbt-proof-part`: judges the specs with `proof_part_of` for `scripts/check_mbt_gate.py`
//! (#3212). Standard input holds a JSON array with the facts of each spec, and standard output gets
//! one object for each of them in the same order.

use std::io::{stdin, stdout, Read, Write};

use check_domain::proof_part::{
  brings_state, exempt, judge, replays_parent, Import, ParentPath, ParentVerdict, ProofPart, Replay, StepLimit,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

const USAGE: &str = "usage: xtask mbt-proof-part < facts.json";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ParentFacts {
  text:          bool,
  empty:         bool,
  absolute:      bool,
  climbs:        bool,
  canonical:     bool,
  qnt:           bool,
  file:          bool,
  in_repository: bool,
  own_spec:      bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReplayFacts {
  of_parent:     bool,
  positive:      bool,
  quint_connect: bool,
  valid:         bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ImportFacts {
  own_spec:  bool,
  of_parent: bool,
  has_state: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Facts {
  parent:               ParentFacts,
  /// The step limits that the registration has, with the values it gives them.
  steps:                Map<String, Value>,
  imports_parent:       bool,
  imports:              Vec<ImportFacts>,
  own_states:           usize,
  own_runs:             usize,
  parent_registrations: usize,
  parent_parts:         usize,
  replays:              Vec<ReplayFacts>,
}

#[derive(Serialize)]
struct Judged {
  exempt:         bool,
  findings:       Vec<&'static str>,
  /// The positions in `imports` of the files that bring state of their own.
  foreign_states: Vec<usize>,
}

fn step_limit(steps: &Map<String, Value>, field: &str) -> StepLimit {
  match steps.get(field) {
    | None => StepLimit::Absent,
    | Some(value) => value.as_i64().map_or(StepLimit::NotInteger, StepLimit::Integer),
  }
}

fn parent_path(facts: &ParentFacts) -> ParentPath {
  ParentPath {
    text:          facts.text,
    empty:         facts.empty,
    absolute:      facts.absolute,
    climbs:        facts.climbs,
    canonical:     facts.canonical,
    qnt:           facts.qnt,
    file:          facts.file,
    in_repository: facts.in_repository,
    own_spec:      facts.own_spec,
  }
}

fn judge_facts(facts: &Facts) -> Judged {
  let foreign_states: Vec<usize> = (facts.imports.iter().enumerate())
    .filter(|(_, i)| brings_state(Import { own_spec: i.own_spec, of_parent: i.of_parent, has_state: i.has_state }))
    .map(|(position, _)| position)
    .collect();
  let replay = |r: &&ReplayFacts| {
    replays_parent(Replay {
      of_parent:     r.of_parent,
      positive:      r.positive,
      quint_connect: r.quint_connect,
      valid:         r.valid,
    })
  };
  let found = judge(ProofPart {
    parent:               parent_path(&facts.parent),
    max_steps:            step_limit(&facts.steps, "max_steps"),
    full_max_steps:       step_limit(&facts.steps, "full_max_steps"),
    imports_parent:       facts.imports_parent,
    foreign_states:       foreign_states.len(),
    own_states:           facts.own_states,
    own_runs:             facts.own_runs,
    parent_registrations: facts.parent_registrations,
    parent_parts:         facts.parent_parts,
    parent_replays:       facts.replays.iter().filter(replay).count(),
  });
  let parent = match found.parent {
    | ParentVerdict::Accepted => None,
    | ParentVerdict::NotText => Some("parent-not-text"),
    | ParentVerdict::NotNormalized => Some("parent-not-normalized"),
    | ParentVerdict::Missing => Some("parent-missing"),
    | ParentVerdict::SelfReference => Some("self-reference"),
  };
  let rules = [
    (found.max_steps, "max-steps"),
    (found.full_max_steps, "full-max-steps"),
    (found.parent_not_imported, "parent-not-imported"),
    (found.foreign_state, "foreign-state"),
    (found.own_state, "own-state"),
    (found.own_run, "own-run"),
    (found.parent_not_registered, "parent-not-registered"),
    (found.chained, "chained"),
    (found.parent_without_replay, "parent-without-replay"),
  ];
  let findings = parent.into_iter().chain(rules.into_iter().filter(|rule| rule.0).map(|rule| rule.1)).collect();
  Judged { exempt: exempt(found), findings, foreign_states }
}

pub(super) fn execute(args: &[String]) -> Result<(), String> {
  if !args.is_empty() {
    return Err(USAGE.into());
  }
  let mut input = String::new();
  stdin().read_to_string(&mut input).map_err(|e| format!("mbt-proof-part: cannot read the facts: {e}"))?;
  let facts: Vec<Facts> = serde_json::from_str(&input).map_err(|e| format!("mbt-proof-part: malformed facts: {e}"))?;
  let judged: Vec<Judged> = facts.iter().map(judge_facts).collect();
  let output = serde_json::to_string(&judged).map_err(|e| format!("mbt-proof-part: {e}"))?;
  writeln!(stdout(), "{output}").map_err(|e| format!("mbt-proof-part: cannot write the verdicts: {e}"))
}
