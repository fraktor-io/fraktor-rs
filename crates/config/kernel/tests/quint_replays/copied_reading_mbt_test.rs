// SPDX-License-Identifier: Apache-2.0

//! Dual-mode (`live` / `cache`) Quint MBT replay of `config_copied_reading_contract.qnt` against `Config::resolve_with`,
//! `Config::render` and `Config::resolve` (#3631, #3649).
//!
//! Every step resolves one document in one pass, in two, or from the text of the first pass.

use std::collections::BTreeSet;

use fraktor_config_kernel::{render::RenderOptions, resolve::ResolveOptions, value::ConfigValue, Config, ConfigError};

use crate::mbt_support_test::{cached_traces, extract_states, field_str, run_mbt, Walks};

const SPEC: &str = "specs/interface/config_copied_reading_contract.qnt";
const SAMPLES: usize = 20;

const fn walks(step: &'static str) -> Walks {
  Walks { main: "config_copied_reading_contract", init: "init", step, samples: SAMPLES }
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

/// A document of the spec: its text, what `late` has in it, and the paths of the field and of its copy.
struct Document {
  text: &'static str,
  late: String,
  given: String,
  paths: [(&'static str, &'static str); 2],
}

impl Document {
  fn of(document: &ConfigValue) -> Self {
    let late = match field_str(member(document, "late"), "tag") {
      | "LateNumber" => "5",
      | "LateList" => "[9]",
      | "LateObject" => r#"{"z":3}"#,
      | other => panic!("unknown value `{other}` of `late`"),
    };
    let (text, late, given, [field, copy]) = match field_str(member(document, "loop"), "tag") {
      | "ReadsItsEntry" => {
        ("b = ${?c}, b = ${late} {x = ${?b.x}}, c = ${?b}", format!("{{x = {late}}}"), late, ["b.x", "c.x"])
      },
      | "CopiesItsCopy" => {
        ("c = {x = ${late}}, a = ${c}, c = ${?a}, a = {x = 1} ${a}", late.to_owned(), late, ["a.x", "c.x"])
      },
      | "JoinsItsCopy" => (
        "a = {x = ${?c.x}[2]}, b.x = ${a}, a = ${?a}, c = ${?b}, b.x = ${?a.x}, c = ${?c.x}",
        late.to_owned(),
        "[2]",
        ["b.x", "c"],
      ),
      | other => panic!("unknown loop `{other}`"),
    };
    Self { text, late, given: given.to_owned(), paths: [("field", field), ("copy", copy)] }
  }

  fn resolved(&self, mode: &str) -> Result<Config, ConfigError> {
    let parsed = Config::parse_str(self.text)?;
    let late = Config::parse_str(&format!("late = {}", self.late))?;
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
  fn reading(&self, config: &Result<Config, ConfigError>, path: &str) -> String {
    match config.as_ref().map(|config| config.get_value(path)) {
      | Ok(Ok(value)) if value.render_json() == self.given => "Given".to_owned(),
      | Ok(Ok(value)) => value.render_json(),
      | Ok(Err(error)) => error.to_string(),
      | Err(_) => "Failed".to_owned(),
    }
  }
}

fn replay_walk(trace: &ConfigValue, seen: &mut BTreeSet<String>) -> Result<(), Mismatch> {
  for step in extract_states(trace) {
    let state = member(step, "state");
    if field_str(member(step, "lastAction"), "tag") == "Begin" {
      continue;
    }
    let document = Document::of(member(state, "document"));
    let mode = field_str(member(member(state, "document"), "mode"), "tag");
    let name = format!("{mode} of {}, late = {}", document.text, document.late);
    let config = document.resolved(mode);
    for (field, path) in document.paths {
      let expected = field_str(member(state, field), "tag");
      let actual = document.reading(&config, path);
      if actual != expected {
        return Err(Mismatch { document: name, field, expected: expected.to_owned(), actual });
      }
    }
    seen.insert(name);
  }
  Ok(())
}

fn replay_traces(traces: &[ConfigValue]) -> Result<BTreeSet<String>, Mismatch> {
  let mut seen = BTreeSet::new();
  traces.iter().try_for_each(|trace| replay_walk(trace, &mut seen))?;
  Ok(seen)
}

/// The walks reach every document: three loops, three values of `late` and three modes.
fn matches_every_document(traces: &[ConfigValue]) {
  let seen = replay_traces(traces).expect("the resolver and the renderer must follow the spec");
  assert_eq!(seen.len(), 27, "{seen:#?}");
}

fn rejects_a_second_pass_that_forgets_the_reading(traces: &[ConfigValue]) {
  let mismatch = replay_traces(traces).expect_err("a second pass that fails must diverge");
  let expected = Mismatch {
    document:
      "TwoPasses of a = {x = ${?c.x}[2]}, b.x = ${a}, a = ${?a}, c = ${?b}, b.x = ${?a.x}, c = ${?c.x}, late = 5"
        .to_owned(),
    field: "field",
    expected: "Failed".to_owned(),
    actual: "Given".to_owned(),
  };
  assert_eq!(mismatch, expected);
}

fn rejects_a_text_that_opens_the_reference(traces: &[ConfigValue]) {
  let mismatch = replay_traces(traces).expect_err("a text that fails must diverge");
  let expected = Mismatch {
    document: "Text of c = {x = ${late}}, a = ${c}, c = ${?a}, a = {x = 1} ${a}, late = 5".to_owned(),
    field: "field",
    expected: "Failed".to_owned(),
    actual: "Given".to_owned(),
  };
  assert_eq!(mismatch, expected);
}

#[test]
fn copied_readings_match_the_cached_walks() {
  matches_every_document(&cached_traces(SPEC, walks("step")));
}

#[test]
fn copied_readings_reject_the_cached_mutants() {
  rejects_a_second_pass_that_forgets_the_reading(&cached_traces(SPEC, walks("mutantStepForgetsTheReading")));
  rejects_a_text_that_opens_the_reference(&cached_traces(SPEC, walks("mutantStepOpensTheReference")));
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn copied_readings_match_quint_spec() {
  let test = "copied_reading_mbt_test::copied_readings_match_quint_spec";
  run_mbt(SPEC, walks("step"), test, matches_every_document);
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn copied_readings_reject_a_second_pass_that_forgets_the_reading() {
  let test = "copied_reading_mbt_test::copied_readings_reject_a_second_pass_that_forgets_the_reading";
  run_mbt(SPEC, walks("mutantStepForgetsTheReading"), test, rejects_a_second_pass_that_forgets_the_reading);
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn copied_readings_reject_a_text_that_opens_the_reference() {
  let test = "copied_reading_mbt_test::copied_readings_reject_a_text_that_opens_the_reference";
  run_mbt(SPEC, walks("mutantStepOpensTheReference"), test, rejects_a_text_that_opens_the_reference);
}
