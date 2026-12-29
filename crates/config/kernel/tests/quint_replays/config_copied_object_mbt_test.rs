// SPDX-License-Identifier: Apache-2.0

//! Dual-mode (`live` / `cache`) Quint MBT replay of `config_copied_object_contract.qnt` against `Config::resolve`
//! (#3632).
//!
//! Every step resolves one document and compares what its fields have.

use std::collections::BTreeSet;

use fraktor_config_kernel::{value::ConfigValue, Config};

use crate::mbt_support_test::{cached_traces, extract_states, field_str, run_mbt, Walks};

const SPEC: &str = "specs/interface/config_copied_object_contract.qnt";
const SAMPLES: usize = 20;

const fn walks(step: &'static str) -> Walks {
  Walks { main: "config_copied_object_contract", init: "init", step, samples: SAMPLES }
}

#[derive(Debug, PartialEq, Eq)]
struct Mismatch {
  document: String,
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
  let mark = if choice("link") == "Optional" { "?" } else { "" };
  let below = if choice("below") == "Number" { "b.x = 1, " } else { "" };
  let copy = match choice("way") {
    | "Copies" => format!("c = ${{{mark}b}}"),
    | "CopiesACopy" => format!("d = ${{{mark}b}}, c = ${{{mark}d}}"),
    | "ReadsTheEntry" => format!("c.x = ${{{mark}b.x}}"),
    | other => panic!("unknown way `{other}`"),
  };
  let fields = format!("{below}b = {{x = ${{?c.x}}}}, {copy}, c = {{x = {{z = 3}}}}");
  match choice("reader") {
    | "NoReader" => fields,
    | "ReadsBefore" => format!("0 = ${{?b.x}}, {fields}"),
    | "ReadsAfter" => format!("zz = ${{?b.x}}, {fields}"),
    | other => panic!("unknown reader `{other}`"),
  }
}

/// What the field at `path` has, in the words of the spec.
fn reading(config: &Config, path: &str) -> String {
  match config.get_value(path) {
    | Ok(value) if value.render_json() == r#"{"z":3}"# => "Written".to_owned(),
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
    let config = Config::parse_str(&document).and_then(|config| config.resolve());
    let config = config.unwrap_or_else(|error| panic!("{document}: {error}"));
    let reader = if document.starts_with('0') { "\"0\"" } else { "zz" };
    for (field, path) in [("entry", "b.x"), ("copy", "c.x"), ("reader", reader)] {
      let expected = field_str(member(state, field), "tag");
      let actual = reading(&config, path);
      if expected != "Unread" && actual != expected {
        return Err(Mismatch { document, field, expected: expected.to_owned(), actual });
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

/// The walks reach every document: two links, two ways to copy, with and without a layer below and three readers, and
/// six documents that read the entry.
fn matches_every_document(traces: &[ConfigValue]) {
  let seen = replay_traces(traces).expect("the resolver must follow the spec");
  assert_eq!(seen.len(), 30, "{seen:#?}");
}

fn rejects_reading_its_own_copy(traces: &[ConfigValue]) {
  let mismatch = replay_traces(traces).expect_err("an entry that has the value of its copy must diverge");
  let expected = Mismatch {
    document: "b = {x = ${?c.x}}, c = ${b}, c = {x = {z = 3}}".to_owned(),
    field: "entry",
    expected: "Written".to_owned(),
    actual: "LeftOut".to_owned(),
  };
  assert_eq!(mismatch, expected);
}

#[test]
fn copied_objects_match_the_cached_walks() {
  matches_every_document(&cached_traces(SPEC, walks("step")));
}

#[test]
fn copied_objects_reject_the_cached_mutants() {
  rejects_reading_its_own_copy(&cached_traces(SPEC, walks("mutantStepReadsItsOwnCopy")));
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn copied_objects_match_quint_spec() {
  let test = "config_copied_object_mbt_test::copied_objects_match_quint_spec";
  run_mbt(SPEC, walks("step"), test, matches_every_document);
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn copied_objects_reject_reading_their_own_copy() {
  let test = "config_copied_object_mbt_test::copied_objects_reject_reading_their_own_copy";
  run_mbt(SPEC, walks("mutantStepReadsItsOwnCopy"), test, rejects_reading_its_own_copy);
}
