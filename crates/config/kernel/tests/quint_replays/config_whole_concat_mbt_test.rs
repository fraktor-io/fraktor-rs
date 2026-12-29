// SPDX-License-Identifier: Apache-2.0

//! Dual-mode (`live` / `cache`) Quint MBT replay of `config_whole_concat_contract.qnt` against `Config::resolve`
//! (#3668).
//!
//! Every step resolves one document in one pass, in two passes, and from the text of the first pass, and compares how
//! that ended and what the two fields have.

use std::collections::BTreeSet;

use fraktor_config_kernel::{render::RenderOptions, resolve::ResolveOptions, value::ConfigValue, Config, ConfigError};

use crate::mbt_support_test::{cached_traces, extract_states, field_str, run_mbt, Walks};

const SPEC: &str = "specs/interface/config_whole_concat_contract.qnt";

const fn walks(step: &'static str, samples: usize) -> Walks {
  Walks { main: "config_whole_concat_contract", init: "init", step, samples }
}

#[derive(Debug, PartialEq, Eq)]
struct Mismatch {
  document: String,
  mode: &'static str,
  field: &'static str,
  expected: String,
  actual: String,
}

fn member<'a>(value: &'a ConfigValue, key: &str) -> &'a ConfigValue {
  let ConfigValue::Object(object) = value else {
    panic!("expected an object with `{key}`, got {value:?}");
  };
  object.get(key).unwrap_or_else(|| panic!("no `{key}` in {value:?}"))
}

/// The text of a document of the spec.
fn document_text(document: &ConfigValue) -> String {
  let choice = |key: &str| field_str(member(document, key), "tag");
  let mark = |key: &str| if choice(key) == "Optional" { "?" } else { "" };
  let start = if choice("begin") == "WithTarget" { "0 = ${?b}, " } else { "" };
  let (entry, above) = match choice("reads") {
    | "Own" => ("y", ""),
    | "Above" => ("w", ", b = {w = 1}"),
    | "Joined" => ("o.x", ""),
    | "Around" => ("o", ""),
    | other => panic!("unknown entry `{other}`"),
  };
  let join = if choice("way") == "Whole" { "" } else { ", b =" };
  let (by, back) = (mark("by"), mark("back"));
  format!("{start}a = {{o = {{x = 1, z = ${{{by}b.{entry}}}}}}}, b = {{y = 1}}{join} ${{{back}a}}{above}")
}

/// The document resolved in one pass, in two, and from the text of the first pass.
fn in_every_mode(document: &str) -> [(&'static str, Result<Config, ConfigError>); 3] {
  let parsed = |text: &str| Config::parse_str(text).unwrap_or_else(|error| panic!("{text}: {error}"));
  let first = parsed(document).resolve_with(ResolveOptions::default().with_allow_unresolved(true));
  let text = first.clone().map(|config| parsed(&config.render(RenderOptions::concise().with_json(false))));
  let finish = |config: Config| config.resolve();
  [("one pass", finish(parsed(document))), ("two passes", first.and_then(finish)), ("text", text.and_then(finish))]
}

/// What the field at `path` has, in the words of the spec.
fn reading(resolved: &Result<Config, ConfigError>, path: &str) -> String {
  let Ok(config) = resolved else {
    return "Unread".to_owned();
  };
  match config.get_value(path) {
    | Ok(value) if value.render_json() == "1" => "Written".to_owned(),
    | Ok(value) => value.render_json(),
    | Err(_) => "LeftOut".to_owned(),
  }
}

fn replay_walk(trace: &ConfigValue, seen: &mut BTreeSet<String>) -> Result<(), Mismatch> {
  for step in extract_states(trace) {
    let state = member(step, "state");
    if field_str(member(step, "lastAction"), "tag") == "Begin" {
      continue;
    }
    let document = document_text(member(state, "document"));
    for (mode, resolved) in in_every_mode(&document) {
      let outcome = if resolved.is_ok() { "Resolved" } else { "Failed" };
      let actual = [
        ("outcome", outcome.to_owned()),
        ("reader", reading(&resolved, "a.o.z")),
        ("joined", reading(&resolved, "b.o.x")),
      ];
      for (field, actual) in actual {
        let expected = field_str(member(state, field), "tag").to_owned();
        if actual != expected {
          return Err(Mismatch { document, mode, field, expected, actual });
        }
      }
    }
    seen.insert(document);
  }
  Ok(())
}

fn replay_traces(traces: &[ConfigValue]) -> Result<BTreeSet<String>, Mismatch> {
  let mut seen = BTreeSet::new();
  traces.iter().try_for_each(|trace| replay_walk(trace, &mut seen))?;
  Ok(seen)
}

/// The walks reach every document of the spec, 30 with a concatenation and 24 without one.
fn matches_every_document(traces: &[ConfigValue]) {
  let seen = replay_traces(traces).expect("the resolver must follow the spec");
  assert_eq!(seen.len(), 54, "{seen:#?}");
}

fn rejects(traces: &[ConfigValue], document: &str, field: &'static str, [expected, actual]: [&str; 2]) {
  let mismatch = replay_traces(traces).expect_err("a walk with the negative control must diverge");
  let [document, expected, actual] = [document, expected, actual].map(str::to_owned);
  assert_eq!(mismatch, Mismatch { document, mode: "one pass", field, expected, actual });
}

/// `a.o.z` has no value from behind `${?a}`, which was the defect.
fn rejects_reading_entry_by_entry(traces: &[ConfigValue]) {
  rejects(traces, "a = {o = {x = 1, z = ${?b.o.x}}}, b = {y = 1} ${?a}", "reader", ["Written", "LeftOut"]);
}

fn rejects_taking_required_as_missing(traces: &[ConfigValue]) {
  rejects(traces, "a = {o = {x = 1, z = ${?b.o.x}}}, b = {y = 1} ${a}", "outcome", ["Resolved", "Failed"]);
}

/// `${?b.o}` closes the cycle, and not the required `${a}` that it leads through.
fn rejects_blaming_the_way(traces: &[ConfigValue]) {
  let document = "a = {o = {x = 1, z = ${?b.o}}}, b = {y = 1}, b = ${a}";
  rejects(traces, document, "outcome", ["Failed", "Resolved"]);
}

#[test]
fn whole_concatenations_match_the_cached_walks() {
  matches_every_document(&cached_traces(SPEC, walks("step", 60)));
}

#[test]
fn whole_concatenations_reject_the_cached_mutants() {
  rejects_reading_entry_by_entry(&cached_traces(SPEC, walks("mutantStepReadsEntryByEntry", 20)));
  rejects_taking_required_as_missing(&cached_traces(SPEC, walks("mutantStepTakesRequiredAsMissing", 20)));
  rejects_blaming_the_way(&cached_traces(SPEC, walks("mutantStepBlamesTheWay", 20)));
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn whole_concatenations_match_quint_spec() {
  let test = "config_whole_concat_mbt_test::whole_concatenations_match_quint_spec";
  run_mbt(SPEC, walks("step", 60), test, matches_every_document);
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn whole_concatenations_reject_reading_entry_by_entry() {
  let test = "config_whole_concat_mbt_test::whole_concatenations_reject_reading_entry_by_entry";
  run_mbt(SPEC, walks("mutantStepReadsEntryByEntry", 20), test, rejects_reading_entry_by_entry);
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn whole_concatenations_reject_taking_required_as_missing() {
  let test = "config_whole_concat_mbt_test::whole_concatenations_reject_taking_required_as_missing";
  run_mbt(SPEC, walks("mutantStepTakesRequiredAsMissing", 20), test, rejects_taking_required_as_missing);
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn whole_concatenations_reject_blaming_the_way() {
  let test = "config_whole_concat_mbt_test::whole_concatenations_reject_blaming_the_way";
  run_mbt(SPEC, walks("mutantStepBlamesTheWay", 20), test, rejects_blaming_the_way);
}
