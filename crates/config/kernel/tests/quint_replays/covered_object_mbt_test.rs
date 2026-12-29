// SPDX-License-Identifier: Apache-2.0

//! Dual-mode (`live` / `cache`) Quint MBT replay of `config_covered_object_contract.qnt` against `Config::resolve_with`,
//! `Config::render` and `Config::resolve` (#3631).
//!
//! Every step resolves one document in one pass, in two, or from the text of the first pass.

use std::collections::BTreeSet;

use fraktor_config_kernel::{render::RenderOptions, resolve::ResolveOptions, value::ConfigValue, Config, ConfigError};

use crate::mbt_support_test::{cached_traces, extract_states, field_str, run_mbt, Walks};

const SPEC: &str = "specs/interface/config_covered_object_contract.qnt";
const SAMPLES: usize = 40;

const fn walks(step: &'static str) -> Walks {
  Walks { main: "config_covered_object_contract", init: "init", step, samples: SAMPLES }
}

#[derive(Debug, PartialEq, Eq)]
struct Mismatch {
  document: String,
  expected: String,
  actual: String,
}

fn member<'a>(value: &'a ConfigValue, key: &str) -> &'a ConfigValue {
  let ConfigValue::Object(object) = value else {
    panic!("expected an object with `{key}`, got {value:?}");
  };
  object.get(key).unwrap_or_else(|| panic!("no `{key}` in {value:?}"))
}

/// The text of a document of the spec, and the path of its copy.
fn document_text(document: &ConfigValue) -> (String, &'static str) {
  let object = match field_str(member(document, "below"), "tag") {
    | "Nothing" => "a.x = ${late}",
    | "OneList" => "a.x = [1], a.x = ${late}",
    | "ListAround" => "a = [1], a = {x = ${late}}",
    | other => panic!("unknown value `{other}` below the object"),
  };
  let (copy, path) = match field_str(member(document, "place"), "tag") {
    | "Beside" => ("b = {x = {x = 2}} ${a}", "b.x"),
    | "Above" => ("b = {x = {x = 2}}, b = ${a}", "b.x"),
    | "Itself" => ("a = {x = {x = 2}} ${a}", "a.x"),
    | "EntryAbove" => ("b.x = {x = 2}, b.x = ${a.x}", "b.x"),
    | other => panic!("unknown place `{other}`"),
  };
  (format!("{object}, {copy}"), path)
}

fn resolved(document: &str, mode: &str) -> Result<Config, ConfigError> {
  let parsed = Config::parse_str(document)?;
  let late = Config::parse_str("late = {z = 3}")?;
  if mode == "Direct" {
    return parsed.with_fallback(&late).resolve();
  }
  let first = parsed.resolve_with(ResolveOptions::new().with_allow_unresolved(true))?;
  match mode {
    | "TwoPasses" => first.with_fallback(&late).resolve(),
    | "Text" => {
      let text = first.render(RenderOptions::concise().with_json(false));
      Config::parse_str(&text)?.with_fallback(&late).resolve()
    },
    | other => panic!("unknown mode `{other}`"),
  }
}

/// What the field at `path` has, in the words of the spec.
fn reading(config: Result<Config, ConfigError>, path: &str) -> String {
  match config.and_then(|config| config.get_value(path)).map(|value| value.render_json()).as_deref() {
    | Ok(r#"{"z":3}"#) => "Alone".to_owned(),
    | Ok(r#"{"x":2,"z":3}"#) => "Merged".to_owned(),
    | Ok(other) => other.to_owned(),
    | Err(error) => error.to_string(),
  }
}

fn replay_walk(trace: &ConfigValue, seen: &mut BTreeSet<String>) -> Result<(), Mismatch> {
  for step in extract_states(trace) {
    let state = member(step, "state");
    if field_str(member(step, "lastAction"), "tag") == "Begin" {
      continue;
    }
    let (text, path) = document_text(member(state, "document"));
    let mode = field_str(member(member(state, "document"), "mode"), "tag");
    let document = format!("{mode} of {text}");
    let expected = field_str(member(state, "copy"), "tag");
    let actual = reading(resolved(&text, mode), path);
    if actual != expected {
      return Err(Mismatch { document, expected: expected.to_owned(), actual });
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

/// The walks reach every document: three values below the object, four places of the copy and three modes.
fn matches_every_document(traces: &[ConfigValue]) {
  let seen = replay_traces(traces).expect("the resolver and the renderer must follow the spec");
  assert_eq!(seen.len(), 36, "{seen:#?}");
}

fn rejects_an_open_copy(traces: &[ConfigValue]) {
  let mismatch = replay_traces(traces).expect_err("a copy that merges with a hidden object must diverge");
  let expected = Mismatch {
    document: "Direct of a.x = [1], a.x = ${late}, b = {x = {x = 2}} ${a}".to_owned(),
    expected: "Merged".to_owned(),
    actual: "Alone".to_owned(),
  };
  assert_eq!(mismatch, expected);
}

fn rejects_a_closed_entry(traces: &[ConfigValue]) {
  let mismatch = replay_traces(traces).expect_err("an entry that has replaced nothing must merge");
  let expected = Mismatch {
    document: "Direct of a = [1], a = {x = ${late}}, b.x = {x = 2}, b.x = ${a.x}".to_owned(),
    expected: "Alone".to_owned(),
    actual: "Merged".to_owned(),
  };
  assert_eq!(mismatch, expected);
}

#[test]
fn covered_objects_match_the_cached_walks() {
  matches_every_document(&cached_traces(SPEC, walks("step")));
}

#[test]
fn covered_objects_reject_the_cached_mutants() {
  rejects_an_open_copy(&cached_traces(SPEC, walks("mutantStepOpensTheCopy")));
  rejects_a_closed_entry(&cached_traces(SPEC, walks("mutantStepClosesTheEntry")));
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn covered_objects_match_quint_spec() {
  let test = "covered_object_mbt_test::covered_objects_match_quint_spec";
  run_mbt(SPEC, walks("step"), test, matches_every_document);
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn covered_objects_reject_an_open_copy() {
  let test = "covered_object_mbt_test::covered_objects_reject_an_open_copy";
  run_mbt(SPEC, walks("mutantStepOpensTheCopy"), test, rejects_an_open_copy);
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn covered_objects_reject_a_closed_entry() {
  let test = "covered_object_mbt_test::covered_objects_reject_a_closed_entry";
  run_mbt(SPEC, walks("mutantStepClosesTheEntry"), test, rejects_a_closed_entry);
}
