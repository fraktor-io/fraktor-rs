// SPDX-License-Identifier: Apache-2.0

//! Dual-mode (`live` / `cache`) Quint MBT replay of `config_include_cycle_contract.qnt` against
//! `fraktor_config_kernel::Config::parse_source` and `Config::resolve` (#3636).
//!
//! Every document of a walk that is over becomes text and is loaded through an in-memory `IncludeResolver`.

use fraktor_config_kernel::{
  include::IncludeOptions,
  value::{ConfigObject, ConfigValue},
  Config, ConfigError,
};
use fraktor_config_port::{ConfigSource, IncludeError, IncludeOutcome, IncludeRequest, IncludeResolver, SourceSyntax};

use crate::mbt_support_test::{extract_states, field_list, field_str, run_mbt, Walks};

const SPEC: &str = "specs/interface/config_include_cycle_contract.qnt";
const SAMPLES: usize = 60;

const fn walks(step: &'static str) -> Walks {
  Walks { main: "config_include_cycle_contract", init: "init", step, samples: SAMPLES }
}

#[derive(Debug, PartialEq, Eq)]
struct Mismatch {
  field: &'static str,
  expected: String,
  actual: String,
}

/// The one document that is included.
struct Included(String);

impl IncludeResolver for Included {
  fn resolve(&self, request: &IncludeRequest) -> Result<IncludeOutcome, IncludeError> {
    Ok(IncludeOutcome::Found(vec![ConfigSource::new(request.target(), SourceSyntax::Conf, self.0.as_str())]))
  }
}

fn member<'a>(value: &'a ConfigValue, key: &str) -> &'a ConfigValue {
  let ConfigValue::Object(object) = value else {
    panic!("expected an object with `{key}`, got {value:?}");
  };
  object.get(key).unwrap_or_else(|| panic!("no `{key}` in {value:?}"))
}

fn tag<'a>(state: &'a ConfigValue, key: &str) -> &'a str {
  field_str(member(state, key), "tag")
}

/// The text of the root document and of the included one.
fn texts(state: &ConfigValue) -> (String, String) {
  let root_x = match member(state, "rootHasX") {
    | ConfigValue::Bool(true, _) => "x { r = 2 }\n",
    | _ => "",
  };
  let statement = match tag(state, "site") {
    | "InObject" => "a { include \"f\" }",
    | "AtRoot" => "include \"f\"",
    | other => panic!("unknown site `{other}`"),
  };
  let stack = match tag(state, "stack") {
    | "LinkOnly" => "x = ${?y}",
    | "LinkThenObject" => "x = ${?y}\nx = { k = 1 }",
    | "ObjectThenLink" => "x = { k = 1 }\nx = ${?y}",
    | other => panic!("unknown stack `{other}`"),
  };
  let mark = if tag(state, "need") == "Optional" { "?" } else { "" };
  let path = if tag(state, "target") == "Whole" { "x" } else { "x.k" };
  (format!("{root_x}{statement}"), format!("{stack}\ny = ${{{mark}{path}}}"))
}

/// The entries of an object, a number, or `nothing`.
fn expected_value(state: &ConfigValue, key: &str) -> String {
  match tag(state, key) {
    | "Nothing" => "nothing".to_owned(),
    | "Number" => "1".to_owned(),
    | "Object" => {
      let entries = field_list(member(member(state, key), "value"), "#set");
      let mut names: Vec<&str> =
        entries.iter().map(|entry| if field_str(entry, "tag") == "Included" { "k=1" } else { "r=2" }).collect();
      names.sort_unstable();
      names.join(" ")
    },
    | other => panic!("unknown value `{other}`"),
  }
}

fn actual_value(object: &ConfigObject, key: &str) -> String {
  let number = |value: &ConfigValue| match value {
    | ConfigValue::Int(number, _) => number.to_string(),
    | other => panic!("expected a number, got {other:?}"),
  };
  match object.get(key) {
    | None => "nothing".to_owned(),
    | Some(ConfigValue::Object(entries)) => {
      entries.entries().iter().map(|(name, value)| format!("{name}={}", number(value))).collect::<Vec<_>>().join(" ")
    },
    | Some(value) => number(value),
  }
}

fn check(field: &'static str, expected: String, actual: String) -> Result<(), Mismatch> {
  if expected == actual {
    Ok(())
  } else {
    Err(Mismatch { field, expected, actual })
  }
}

fn replay_document(state: &ConfigValue) -> Result<(), Mismatch> {
  let (root, included) = texts(state);
  let source = ConfigSource::new("root", SourceSyntax::Conf, root);
  let config = Config::parse_source(&source, &Included(included), IncludeOptions::default()).expect("a valid text");
  let resolved = config.resolve();
  let outcome = match &resolved {
    | Ok(_) => "Resolved",
    | Err(ConfigError::UnresolvedSubstitution { .. } | ConfigError::Cycle { .. }) => "Refused",
    | Err(other) => panic!("no outcome of the spec for {other:?}"),
  };
  check("phase", tag(state, "phase").to_owned(), outcome.to_owned())?;
  let Ok(resolved) = resolved else {
    return Ok(());
  };
  let object = match (tag(state, "site"), resolved.root().get("a")) {
    | ("InObject", Some(ConfigValue::Object(object))) => object,
    | ("AtRoot", None) => resolved.root(),
    | (site, other) => panic!("no object of the document for {site}: {other:?}"),
  };
  check("x", expected_value(state, "x"), actual_value(object, "x"))?;
  check("y", expected_value(state, "y"), actual_value(object, "y"))
}

/// Returns the number of documents that were compared.
fn replay_traces(traces: &[ConfigValue]) -> Result<usize, Mismatch> {
  let mut documents = 0;
  for step in traces.iter().flat_map(extract_states) {
    let state = member(step, "state");
    if matches!(tag(state, "phase"), "Resolved" | "Refused") {
      replay_document(state)?;
      documents += 1;
    }
  }
  Ok(documents)
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn include_cycles_match_quint_spec() {
  let documents =
    run_mbt(SPEC, walks("step"), "config_include_cycle_mbt_test::include_cycles_match_quint_spec", replay_traces)
      .expect("a cycle in an included document must follow the spec");
  assert!(documents > SAMPLES, "expected more than one document in a walk, got {documents} documents");
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn include_cycles_reject_keeping_an_omission() {
  let mismatch = run_mbt(
    SPEC,
    walks("mutantStepKeepOmission"),
    "config_include_cycle_mbt_test::include_cycles_reject_keeping_an_omission",
    replay_traces,
  )
  .expect_err("a reference that stays without a value after its cycle must diverge");
  assert_eq!((mismatch.field, mismatch.expected.as_str()), ("y", "nothing"), "{mismatch:?}");
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn include_cycles_reject_forgiving_a_required_reference() {
  let mismatch = run_mbt(
    SPEC,
    walks("mutantStepForgiveRequired"),
    "config_include_cycle_mbt_test::include_cycles_reject_forgiving_a_required_reference",
    replay_traces,
  )
  .expect_err("a required reference that goes without a value must diverge");
  assert_eq!((mismatch.field, mismatch.actual.as_str()), ("phase", "Refused"), "{mismatch:?}");
}
