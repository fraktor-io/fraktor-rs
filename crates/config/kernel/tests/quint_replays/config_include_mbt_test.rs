// SPDX-License-Identifier: Apache-2.0

//! Dual-mode (`live` / `cache`) Quint MBT replay of `config_include_contract.qnt` against
//! `fraktor_config_kernel::Config::parse_source` with an in-memory `IncludeResolver` (#1020).
//!
//! Every document of a walk becomes text, and each load that is over in the walk is run once from its start.

use std::cell::Cell;

use fraktor_config_domain::include::{IncludePathPolicy, PathVerdict};
use fraktor_config_kernel::{include::IncludeOptions, value::ConfigValue, Config, ConfigError};
use fraktor_config_port::{ConfigSource, IncludeError, IncludeOutcome, IncludeRequest, IncludeResolver, SourceSyntax};

use crate::mbt_support_test::{extract_states, field_bigint, field_list, field_str, run_mbt, Walks};

const SPEC: &str = "specs/interface/config_include_contract.qnt";
const SAMPLES: usize = 40;
const MAX_DEPTH: u32 = 2;

const fn walks(step: &'static str) -> Walks {
  Walks { main: "config_include_contract", init: "init", step, samples: SAMPLES }
}

#[derive(Debug, PartialEq, Eq)]
struct Mismatch {
  field: &'static str,
  expected: String,
  actual: String,
}

/// The names of the documents and their texts.
struct Documents {
  texts: Vec<(String, String)>,
  asked: Cell<u64>,
}

impl Documents {
  fn text(&self, name: &str) -> Option<&str> {
    self.texts.iter().find(|(known, _)| known == name).map(|(_, text)| text.as_str())
  }

  fn source(&self, name: &str) -> Option<ConfigSource> {
    self.text(name).map(|text| ConfigSource::new(name, SourceSyntax::Conf, text))
  }
}

impl IncludeResolver for Documents {
  fn resolve(&self, request: &IncludeRequest) -> Result<IncludeOutcome, IncludeError> {
    self.asked.set(self.asked.get() + 1);
    // Whatever lies outside is one document, however the path leads there.
    let name = if request.target().contains("Outside") { "Outside" } else { request.target() };
    Ok(self.source(name).map_or(IncludeOutcome::Missing, |source| IncludeOutcome::Found(vec![source])))
  }
}

fn member<'a>(value: &'a ConfigValue, key: &str) -> &'a ConfigValue {
  let ConfigValue::Object(object) = value else {
    panic!("expected an object with `{key}`, got {value:?}");
  };
  object.get(key).unwrap_or_else(|| panic!("no `{key}` in {value:?}"))
}

fn tag(value: &ConfigValue) -> &str {
  field_str(value, "tag")
}

/// `Name` or `Name(Payload)` of a value of a sum type.
fn variant(value: &ConfigValue) -> String {
  match member(value, "value") {
    | payload @ ConfigValue::Object(object) if object.get("tag").is_some() => {
      format!("{}({})", tag(value), tag(payload))
    },
    | _ => tag(value).to_owned(),
  }
}

fn flag(value: &ConfigValue, key: &str) -> bool {
  match member(value, key) {
    | ConfigValue::Bool(flag, _) => *flag,
    | other => panic!("expected a boolean `{key}`, got {other:?}"),
  }
}

/// Each document has a field with its own name, which tells that it was read, and the field `k` that all of them share.
fn document_text(name: &str, document: &ConfigValue) -> String {
  let target = match variant(member(document, "target")).as_str() {
    | "Missing" => "Absent",
    | "AboveRoot" => "../Outside",
    | "Absolute" => "/Outside",
    | "Present(Root)" => "Root",
    | "Present(First)" => "First",
    | "Present(Second)" => "Second",
    | other => panic!("unknown target `{other}`"),
  };
  let statement = if flag(document, "required") { format!("required(\"{target}\")") } else { format!("\"{target}\"") };
  let field = format!("k = {name}");
  match tag(member(document, "place")) {
    | "BeforeInclude" => format!("{name} = 1\n{field}\ninclude {statement}"),
    | "AfterInclude" => format!("{name} = 1\ninclude {statement}\n{field}"),
    | other => panic!("unknown place `{other}`"),
  }
}

fn documents_of(state: &ConfigValue) -> Documents {
  let texts = field_list(member(state, "documents"), "#map")
    .iter()
    .map(|pair| match pair {
      | ConfigValue::List(pair, _) => (tag(&pair[0]).to_owned(), document_text(tag(&pair[0]), &pair[1])),
      | other => panic!("expected a pair, got {other:?}"),
    })
    .collect();
  Documents { texts, asked: Cell::new(0) }
}

fn outcome_of(result: &Result<Config, ConfigError>) -> &'static str {
  match result {
    | Ok(_) => "Loaded",
    | Err(ConfigError::Include { reason, .. }) if reason.contains("was not found") => "Failed(RequiredMissing)",
    | Err(ConfigError::IncludeCycle { .. }) => "Failed(IncludeCycle)",
    | Err(ConfigError::IncludeBudgetExceeded { .. }) => "Failed(DepthExceeded)",
    | Err(ConfigError::IncludeDenied { verdict: PathVerdict::AboveRoot, .. }) => "Failed(PathAboveRoot)",
    | Err(ConfigError::IncludeDenied { verdict: PathVerdict::Absolute, .. }) => "Failed(PathAbsolute)",
    | Err(other) => panic!("no reason of the spec for {other:?}"),
  }
}

/// What the spec says that the loaded configuration holds.
fn expected_json(state: &ConfigValue) -> String {
  let mut fields: Vec<String> =
    field_list(state, "opened").iter().map(|document| format!(r#""{}":1"#, tag(document))).collect();
  fields.push(format!(r#""k":"{}""#, tag(member(member(state, "winner"), "value"))));
  fields.sort_unstable();
  format!("{{{}}}", fields.join(","))
}

fn check(field: &'static str, expected: String, actual: String) -> Result<(), Mismatch> {
  if expected == actual {
    Ok(())
  } else {
    Err(Mismatch { field, expected, actual })
  }
}

fn replay_load(state: &ConfigValue) -> Result<(), Mismatch> {
  let documents = documents_of(state);
  let policy = if flag(state, "optIn") { IncludePathPolicy::AllowOutsideRoot } else { IncludePathPolicy::InsideRoot };
  let options = IncludeOptions::new().with_max_depth(MAX_DEPTH).with_path_policy(policy);
  let root = documents.source("Root").expect("the root document");
  let result = Config::parse_source(&root, &documents, options);
  check("outcome", variant(member(state, "outcome")), outcome_of(&result).to_owned())?;
  check("asked", field_bigint(state, "asked").to_string(), documents.asked.get().to_string())?;
  match result {
    | Ok(config) => check("fields", expected_json(state), config.to_string()),
    | Err(_) => Ok(()),
  }
}

/// Returns the number of loads that were compared.
fn replay_traces(traces: &[ConfigValue]) -> Result<usize, Mismatch> {
  let mut loads = 0;
  for step in traces.iter().flat_map(extract_states) {
    let state = member(step, "state");
    if tag(member(state, "outcome")) != "Loading" {
      replay_load(state)?;
      loads += 1;
    }
  }
  Ok(loads)
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn includes_match_quint_spec() {
  let loads = run_mbt(SPEC, walks("step"), "config_include_mbt_test::includes_match_quint_spec", replay_traces)
    .expect("the load must follow the spec");
  assert!(loads > SAMPLES, "expected more than one load in a walk, got {loads} loads");
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn includes_reject_accepting_an_escape_by_default() {
  let mismatch = run_mbt(
    SPEC,
    walks("mutantStepAcceptEscapeByDefault"),
    "config_include_mbt_test::includes_reject_accepting_an_escape_by_default",
    replay_traces,
  )
  .expect_err("a path above the root that is read without the opt-in must diverge");
  assert_eq!((mismatch.field, mismatch.actual.as_str()), ("outcome", "Failed(PathAboveRoot)"), "{mismatch:?}");
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn includes_reject_ignoring_required() {
  let mismatch = run_mbt(
    SPEC,
    walks("mutantStepIgnoreRequired"),
    "config_include_mbt_test::includes_reject_ignoring_required",
    replay_traces,
  )
  .expect_err("a required document that is missing and does not fail must diverge");
  assert_eq!((mismatch.field, mismatch.actual.as_str()), ("outcome", "Failed(RequiredMissing)"), "{mismatch:?}");
}
