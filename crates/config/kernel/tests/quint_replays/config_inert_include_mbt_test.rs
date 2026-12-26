// SPDX-License-Identifier: Apache-2.0

//! Dual-mode (`live` / `cache`) Quint MBT replay of `config_inert_include_contract.qnt` against
//! `fraktor_config_kernel::Config::parse_str_ignoring_includes` (#3101).
//!
//! Every step adds the text of one piece, and the document so far is parsed as if it ended there.

use fraktor_config_kernel::{value::ConfigValue, Config, ConfigError};

use crate::mbt_support_test::{extract_states, field_str, run_mbt, Walks};

const SPEC: &str = "specs/interface/config_inert_include_contract.qnt";
const SAMPLES: usize = 20;

const fn walks(step: &'static str) -> Walks {
  Walks { main: "config_inert_include_contract", init: "init", step, samples: SAMPLES }
}

#[derive(Debug, PartialEq, Eq)]
struct Mismatch {
  /// The piece that the step added.
  piece: String,
  field: &'static str,
  expected: String,
  actual: String,
}

impl Mismatch {
  fn new(piece: &str, field: &'static str, expected: &str, actual: &str) -> Self {
    Self { piece: piece.into(), field, expected: expected.into(), actual: actual.into() }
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

fn piece_text(piece: &str) -> &'static str {
  match piece {
    | "Statement(Quoted)" => r#"include "f""#,
    | "Statement(TripleQuoted)" => r#"include """f""""#,
    | "Statement(FileName)" => r#"include file("f")"#,
    | "Statement(ClasspathName)" => r#"include classpath( "f" )"#,
    | "Statement(UrlName)" => r#"include url("http://h/f")"#,
    | "Statement(Required)" => r#"include required("f")"#,
    | "Statement(RequiredFile)" => r#"include required( file("f") )"#,
    | "Statement(NameOnNextLine)" => "include\n \"f\"",
    | "Broken(NoName)" => "include",
    | "Broken(UsedAsKey)" => "include = 1",
    | "Broken(UnquotedName)" => "include f",
    | "Broken(SubstitutedName)" => "include ${f}",
    | "Broken(SpacedParenthesis)" => r#"include file ("f")"#,
    | "Broken(RequiredTwice)" => r#"include required(required("f"))"#,
    | "Broken(UnquotedFile)" => "include file(f)",
    | "Broken(UnclosedFile)" => r#"include file("f""#,
    | "Broken(JoinedNames)" => r#"include "f" "g""#,
    | "Broken(InvalidUrl)" => r#"include url("f")"#,
    | "Field(Plain)" => "k = 1",
    | "Field(QuotedInclude)" => r#""include" = 1"#,
    | "Field(LaterInclude)" => "foo include = 1",
    | "Field(LongerWord)" => "includes = 1",
    | "Comma" => ",",
    | "Newline" => "\n",
    | other => panic!("unknown piece `{other}`"),
  }
}

fn key_name(key: &str) -> &'static str {
  match key {
    | "Plain" => "k",
    | "QuotedInclude" => "include",
    | "LaterInclude" => "foo include",
    | "LongerWord" => "includes",
    | other => panic!("unknown key `{other}`"),
  }
}

/// What stands around the pieces: the text before and after them, then the same for the rendered `Config`.
fn frame(scope: &str) -> [&'static str; 4] {
  match scope {
    | "BareRoot" => ["", "", "{", "}"],
    | "BracedRoot" => ["{", "}", "{", "}"],
    | "Nested" => ["o {", "}", r#"{"o":{"#, "}}"],
    | other => panic!("unknown scope `{other}`"),
  }
}

fn verdict_of(error: &ConfigError) -> &'static str {
  let ConfigError::Parse { reason, .. } = error else {
    panic!("expected a parse error, got {error:?}");
  };
  [
    ("expected a quoted resource name", "Refused(NoResourceName)"),
    ("expected a quoted string", "Refused(NoQuotedArgument)"),
    ("expected ')'", "Refused(NoClosingParenthesis)"),
    ("invalid URL", "Refused(NotAUrl)"),
    ("between object fields", "Refused(NoSeparator)"),
    ("duplicate comma", "Refused(RepeatedComma)"),
    ("forbidden character in object key", "Refused(LeadingComma)"),
  ]
  .into_iter()
  .find_map(|(text, verdict)| reason.contains(text).then_some(verdict))
  .unwrap_or_else(|| panic!("no rule of the spec for `{reason}`"))
}

fn expected_json(state: &ConfigValue, open: &str, close: &str) -> String {
  let ConfigValue::List(keys, _) = member(member(state, "fields"), "#set") else {
    panic!("expected a set of keys");
  };
  let mut names: Vec<&str> = keys.iter().map(|key| key_name(tag(key))).collect();
  names.sort_unstable();
  let fields: Vec<String> = names.iter().map(|name| format!(r#""{name}":1"#)).collect();
  format!("{open}{}{close}", fields.join(","))
}

fn replay_walk(trace: &ConfigValue) -> Result<usize, Mismatch> {
  let mut pieces = String::new();
  let states = extract_states(trace);
  for step in states {
    let (state, action) = (member(step, "state"), member(step, "lastAction"));
    let piece = if tag(action) == "Begin" {
      pieces.clear();
      "Begin".to_owned()
    } else {
      let piece = variant(member(action, "value"));
      pieces.push_str(piece_text(&piece));
      piece
    };
    let [before, after, open, close] = frame(tag(member(state, "scope")));
    let parsed = Config::parse_str_ignoring_includes(&format!("{before}{pieces}{after}"));
    let expected = variant(member(state, "verdict"));
    let actual = parsed.as_ref().map_or_else(verdict_of, |_| "Parsed");
    if actual != expected {
      return Err(Mismatch::new(&piece, "verdict", &expected, actual));
    }
    if let Ok(config) = parsed {
      let (expected, actual) = (expected_json(state, open, close), config.to_string());
      if actual != expected {
        return Err(Mismatch::new(&piece, "fields", &expected, &actual));
      }
    }
  }
  Ok(states.len())
}

fn replay_traces(traces: &[ConfigValue]) -> Result<usize, Mismatch> {
  traces.iter().map(replay_walk).sum()
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn inert_includes_match_quint_spec() {
  let steps =
    run_mbt(SPEC, walks("step"), "config_inert_include_mbt_test::inert_includes_match_quint_spec", replay_traces)
      .expect("the parser must follow the spec");
  assert!(steps > SAMPLES, "expected walks with more than their first state, got {steps} states");
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn inert_includes_rejects_following_required() {
  let mismatch = run_mbt(
    SPEC,
    walks("mutantStepFollowsRequired"),
    "config_inert_include_mbt_test::inert_includes_rejects_following_required",
    replay_traces,
  )
  .expect_err("a required include that fails must diverge");
  assert_eq!(mismatch, Mismatch::new("Statement(Required)", "verdict", "Refused(NoResourceName)", "Parsed"));
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn inert_includes_rejects_dropping_malformed() {
  let mismatch = run_mbt(
    SPEC,
    walks("mutantStepDropsMalformed"),
    "config_inert_include_mbt_test::inert_includes_rejects_dropping_malformed",
    replay_traces,
  )
  .expect_err("a malformed include that is dropped must diverge");
  assert_eq!(mismatch, Mismatch::new("Broken(NoName)", "verdict", "Parsed", "Refused(NoResourceName)"));
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn inert_includes_rejects_a_missing_separator() {
  let mismatch = run_mbt(
    SPEC,
    walks("mutantStepNeedsNoSeparator"),
    "config_inert_include_mbt_test::inert_includes_rejects_a_missing_separator",
    replay_traces,
  )
  .expect_err("a field right behind an include must diverge");
  assert_eq!(mismatch, Mismatch::new("Field(Plain)", "verdict", "Parsed", "Refused(NoSeparator)"));
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn inert_includes_rejects_keeping_the_keyword() {
  let mismatch = run_mbt(
    SPEC,
    walks("mutantStepKeepsTheKeyword"),
    "config_inert_include_mbt_test::inert_includes_rejects_keeping_the_keyword",
    replay_traces,
  )
  .expect_err("an include that leaves a field must diverge");
  assert_eq!((mismatch.piece.as_str(), mismatch.field), ("Statement(Quoted)", "fields"));
  assert!(mismatch.expected.contains(r#""include":1"#), "{mismatch:?}");
  assert!(!mismatch.actual.contains(r#""include":1"#), "{mismatch:?}");
}
