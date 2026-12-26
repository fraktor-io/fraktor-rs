// SPDX-License-Identifier: Apache-2.0

//! Dual-mode (`live` / `cache`) Quint MBT replay of `config_self_reference_boundary.qnt` (#1015).
//!
//! Every step that decides something is compared with the decision type that the resolver uses, and
//! every finished document with the outcome of `Config::resolve`.

use std::collections::BTreeMap;

use fraktor_config_domain::resolve::{CycleVerdict, MemoScope, StackWindow};
use fraktor_config_kernel::{value::ConfigValue, Config, ConfigError};

use crate::mbt_support_test::{
  extract_states, field, field_bool, field_list, field_map, field_str, integer, run_mbt, QuintModel,
};

const SPEC: &str = "specs/boundary/config_self_reference_boundary.qnt";
const MODEL: QuintModel = QuintModel { main: "config_self_reference", max_steps: 200 };
/// One trace resolves every document of the model, in a random order.
const SAMPLES: usize = 1;
const DOCUMENTS: usize = 11;

#[derive(Debug, Clone, PartialEq, Eq)]
struct Mismatch {
  document: String,
  /// Steps since the document was chosen.
  step: usize,
  action: String,
  field: String,
  expected: String,
  actual: String,
}

struct Replay {
  documents: usize,
  decisions: usize,
  mismatches: Vec<Mismatch>,
}

impl Replay {
  /// Returns the first divergence inside `document`.
  fn first_in(&self, document: &str) -> Option<&Mismatch> {
    self.mismatches.iter().find(|mismatch| mismatch.document == document)
  }

  /// Returns the action and the field of the first divergence in every document that has one.
  fn first_divergences(&self) -> BTreeMap<&str, (&str, &str)> {
    let mut found = BTreeMap::new();
    for mismatch in &self.mismatches {
      found.entry(mismatch.document.as_str()).or_insert((mismatch.action.as_str(), mismatch.field.as_str()));
    }
    found
  }

  /// Returns the divergence of `field` in the outcome of `document`.
  fn outcome_of(&self, document: &str, field: &str) -> Option<(&str, &str, &str)> {
    let found = self.mismatches.iter().find(|mismatch| mismatch.document == document && mismatch.field == field)?;
    Some((&found.action, &found.expected, &found.actual))
  }
}

/// Decodes a value of the model to compact JSON.
fn decode(value: i64) -> Option<String> {
  match value {
    | 0 => None,
    | 1 => Some("1".to_owned()),
    | 5 => Some("2".to_owned()),
    | 2 => Some("{}".to_owned()),
    | list if list % 4 == 3 => Some(format!("[{}]", decode(list / 4).unwrap_or_default())),
    | object => {
      assert_eq!(object % 4, 0, "unknown value {object}");
      decode(object / 4).map(|child| format!("{{\"x\":{child}}}"))
    },
  }
}

fn hocon(layers: &ConfigValue) -> String {
  let mut document = String::new();
  for (path, definitions) in field_map(layers, "layers") {
    let ConfigValue::List(definitions, _) = definitions else {
      panic!("expected the definitions of `{path}`");
    };
    for definition in definitions.iter().rev() {
      let target = field_str(definition, "target");
      let inner = if field_bool(definition, "inner") { ".x" } else { "" };
      let mark = if field_bool(definition, "optional") { "?" } else { "" };
      let body = match field_str(definition, "body") {
        | "one" => "1".to_owned(),
        | "two" => "2".to_owned(),
        | "empty" => "{}".to_owned(),
        | "ref" => format!("${{{mark}{target}{inner}}}"),
        | "list" => format!("[${{{mark}{target}{inner}}}]"),
        | other => panic!("unknown body `{other}`"),
      };
      let child = if field_bool(definition, "child") { ".x" } else { "" };
      document.push_str(&format!("{path}{child} = {body}\n"));
    }
  }
  document
}

/// Compares the decision of the step from `before` to `after` with the domain crate.
fn decision(action: &str, before: &ConfigValue, after: &ConfigValue) -> Option<(&'static str, String, String)> {
  let frames = field_list(before, "frames");
  let own = frames.len().checked_sub(1)?;
  let top = &frames[own];
  let path = field_str(top, "path");
  let layer = usize::try_from(integer(field(top, "layer"))).expect("layer index");
  let layers = field_map(before, "layers");
  let ConfigValue::List(definitions, _) = layers[path] else {
    panic!("expected the definitions of `{path}`");
  };
  match action {
    | "completeField" => {
      let restricted = field_map(top, "scope").values().any(|first| integer(first) > 0);
      let cycle_at = usize::try_from(integer(field(top, "cycleAt"))).expect("cycle head");
      let head = Some(cycle_at).filter(|head| *head < frames.len());
      let has_value = integer(field(top, "acc")) != 0;
      let actual = MemoScope::decide(restricted, head, own, has_value);
      Some(("decided", field_str(after, "decided").to_owned(), format!("{actual:?}")))
    },
    | "unwindCycle" => {
      let head = usize::try_from(integer(field(field(before, "reply"), "cycleAt"))).expect("cycle head");
      let actual = CycleVerdict::decide(field_bool(&definitions[layer], "optional"), head, own);
      Some(("decided", field_str(after, "decided").to_owned(), format!("{actual:?}")))
    },
    | "lookUp" => {
      let entered = field_list(after, "frames").get(frames.len())?;
      let definition = &definitions[layer];
      let window = StackWindow::below(layer, definitions.len());
      if window.is_empty() || field_str(definition, "body") != "ref" || field_bool(definition, "child") {
        return None;
      }
      let first_visible = integer(field_map(entered, "scope")[path]);
      Some(("frames.scope", first_visible.to_string(), window.start().to_string()))
    },
    | _ => None,
  }
}

/// Compares a finished document of the model with the public resolver.
fn outcomes(state: &ConfigValue) -> Vec<(&'static str, String, String)> {
  let document = hocon(state);
  let expected = field_str(state, "outcome").to_owned();
  let resolved = Config::parse_str(&document).unwrap_or_else(|e| panic!("parse `{document}`: {e}")).resolve();
  let actual = match &resolved {
    | Ok(_) => "resolved",
    | Err(ConfigError::Cycle { .. }) => "cycle",
    | Err(ConfigError::UnresolvedSubstitution { .. }) => "unresolved",
    | Err(other) => panic!("unexpected error for `{document}`: {other:?}"),
  };
  let mut compared = vec![("outcome", expected.clone(), actual.to_owned())];
  if let (Ok(config), "resolved") = (resolved, expected.as_str()) {
    let known = field_map(state, "known");
    for name in ["a", "b", "c"] {
      let actual = config.root().get(name).map(ToString::to_string);
      compared.push((name, format!("{:?}", decode(integer(known[name]))), format!("{actual:?}")));
    }
  }
  compared
}

fn replay(traces: &[ConfigValue]) -> Replay {
  let mut result = Replay { documents: 0, decisions: 0, mismatches: Vec::new() };
  for trace in traces {
    let mut step = 0;
    for pair in extract_states(trace).windows(2) {
      let (before, after) = (&pair[0], &pair[1]);
      let action = field_str(after, "mbt::actionTaken");
      step = if action == "choose" { 0 } else { step + 1 };
      let mut compared = Vec::new();
      if let Some(checked) = decision(action, before, after) {
        result.decisions += 1;
        compared.push(checked);
      }
      if field_str(before, "phase") == "run" && field_str(after, "phase") == "choose" {
        result.documents += 1;
        compared.extend(outcomes(after));
      }
      for (name, expected, actual) in compared {
        if expected != actual {
          result.mismatches.push(Mismatch {
            document: field_str(after, "chosen").to_owned(),
            step,
            action: action.to_owned(),
            field: name.to_owned(),
            expected,
            actual,
          });
        }
      }
    }
  }
  result
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_self_reference_matches_quint_spec() {
  let result = run_mbt(
    SPEC,
    &MODEL,
    "init",
    SAMPLES,
    "config_self_reference_mbt_test::config_self_reference_matches_quint_spec",
    replay,
  );
  assert_eq!(result.mismatches, []);
  assert_eq!(result.documents, DOCUMENTS, "the trace must finish every document of the model");
  assert!(result.decisions > DOCUMENTS, "only {} decisions compared", result.decisions);
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_self_reference_rejects_global_commit() {
  let result = run_mbt(
    SPEC,
    &MODEL,
    "initGlobalCommit",
    SAMPLES,
    "config_self_reference_mbt_test::config_self_reference_rejects_global_commit",
    replay,
  );
  let expected_documents =
    ["childPath", "exchange", "listCycle", "nestedMerge"].map(|document| (document, ("completeField", "decided")));
  assert_eq!(result.first_divergences(), BTreeMap::from(expected_documents));
  // Counterexample 2: `b` below its latest definition is complete, and the mutant retains that value
  // for the whole document.
  let expected = Mismatch {
    document: "nestedMerge".to_owned(),
    step: 12,
    action: "completeField".to_owned(),
    field: "decided".to_owned(),
    expected: "Document".to_owned(),
    actual: "Restricted".to_owned(),
  };
  assert_eq!(result.first_in("nestedMerge"), Some(&expected));
  // Counterexample 1: the leaked value of `a` reaches the resolved document.
  assert_eq!(result.outcome_of("listCycle", "a"), Some(("finishDocument", "Some(\"1\")", "Some(\"[1]\")")));
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_self_reference_rejects_sees_itself() {
  let result = run_mbt(
    SPEC,
    &MODEL,
    "initSeesItself",
    SAMPLES,
    "config_self_reference_mbt_test::config_self_reference_rejects_sees_itself",
    replay,
  );
  let expected_documents =
    ["childPath", "exchange", "listCycle", "nestedMerge"].map(|document| (document, ("lookUp", "frames.scope")));
  assert_eq!(result.first_divergences(), BTreeMap::from(expected_documents));
  let first = result.first_in("exchange").expect("the lookup of `b` must diverge");
  assert_eq!((first.action.as_str(), first.field.as_str()), ("lookUp", "frames.scope"));
  assert_eq!((first.expected.as_str(), first.actual.as_str()), ("0", "1"));
  assert_eq!(result.outcome_of("exchange", "outcome"), Some(("unwindCycle", "cycle", "resolved")));
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_self_reference_rejects_optional_cycle_fails() {
  let result = run_mbt(
    SPEC,
    &MODEL,
    "initOptionalCycleFails",
    SAMPLES,
    "config_self_reference_mbt_test::config_self_reference_rejects_optional_cycle_fails",
    replay,
  );
  let expected_documents = ["nestedMerge", "optionalInMerge", "optionalPair", "optionalSelf"]
    .map(|document| (document, ("unwindCycle", "decided")));
  assert_eq!(result.first_divergences(), BTreeMap::from(expected_documents));
  let first = result.first_in("optionalSelf").expect("the cycle of `a` must diverge");
  assert_eq!((first.action.as_str(), first.field.as_str()), ("unwindCycle", "decided"));
  assert_eq!((first.expected.as_str(), first.actual.as_str()), ("Fail", "Omit"));
  assert_eq!(result.outcome_of("optionalSelf", "outcome"), Some(("unwindCycle", "cycle", "resolved")));
}
