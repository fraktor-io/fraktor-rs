// SPDX-License-Identifier: Apache-2.0

//! Dual-mode (`live` / `cache`) Quint MBT replay of `config_resolution_contract.qnt` against
//! `fraktor_config_kernel::Config::resolve` (#1013, #1014, #1015, #1016, #3128, #3501, #3512, #3513, #3531, #3541,
//! #3568), partial resolves (#3178), and the fallback to an in-memory environment (#1018,
//! #3527).

use std::{
  collections::{BTreeMap, BTreeSet},
  iter::successors,
};

use fraktor_config_kernel::{
  resolve::ResolveOptions,
  value::{ConfigValue, Unresolved},
  Config, ConfigError,
};
use fraktor_config_port::{EnvError, EnvProvider};

use crate::mbt_support_test::{
  bigint, cached_traces, extract_states, field_bigint, field_list, field_str, field_str_map, run_mbt, Walks,
};

const SPEC: &str = "specs/interface/config_resolution_contract.qnt";
const POSITIVE_SAMPLES: usize = 40;
const LINK_SAMPLES: usize = 60;
const MUTANT_SAMPLES: usize = 40;
/// Enough for the walks to read from every place of a reference.
const LIST_SAMPLES: usize = 120;
/// `DEPTH_LIMIT` of the spec. It is no value of `budgetLimit`, so the limit in the error tells the two apart.
const DEPTH_LIMIT: usize = 4;

const fn link_walks(init: &'static str) -> Walks {
  Walks { main: "config_resolution", init, step: "stepLinks", samples: LINK_SAMPLES }
}

const fn self_reference_walks(init: &'static str) -> Walks {
  Walks { main: "config_resolution", init, step: "stepSelfReferences", samples: LINK_SAMPLES }
}

const fn object_walks(init: &'static str) -> Walks {
  Walks { main: "config_resolution", init, step: "stepObjects", samples: POSITIVE_SAMPLES }
}

const fn list_walks(init: &'static str) -> Walks {
  Walks { main: "config_resolution", init, step: "stepLists", samples: LIST_SAMPLES }
}

const fn path_walks(init: &'static str) -> Walks {
  Walks { main: "config_resolution", init, step: "stepPaths", samples: LIST_SAMPLES }
}

const fn entry_walks(init: &'static str) -> Walks {
  Walks { main: "config_resolution", init, step: "stepEntries", samples: LIST_SAMPLES }
}

const fn stack_walks(init: &'static str) -> Walks {
  Walks { main: "config_resolution", init, step: "stepStacks", samples: LIST_SAMPLES }
}

const fn conflicting_append_walk(init: &'static str) -> Walks {
  Walks { main: "config_resolution", init, step: "stepConflictingAppend", samples: 1 }
}

const fn copy_walks(init: &'static str) -> Walks {
  Walks { main: "config_resolution", init, step: "stepCopies", samples: LIST_SAMPLES }
}

const fn environment_walks(init: &'static str) -> Walks {
  Walks { main: "config_resolution", init, step: "stepEnvironment", samples: LIST_SAMPLES }
}

const fn omission_walks(init: &'static str) -> Walks {
  Walks { main: "config_resolution", init, step: "stepOmissions", samples: LIST_SAMPLES }
}

const fn whole_value_walks(init: &'static str) -> Walks {
  Walks { main: "config_resolution", init, step: "stepWholeValues", samples: LIST_SAMPLES }
}

const fn walks(init: &'static str, samples: usize) -> Walks {
  Walks { main: "config_resolution", init, step: "step", samples }
}

const fn step_walks(step: &'static str) -> Walks {
  Walks { main: "config_resolution", init: "init", step, samples: MUTANT_SAMPLES }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Mismatch {
  trace_index: usize,
  step_index: usize,
  action: String,
  field: &'static str,
  expected: String,
  actual: String,
}

fn build_hocon(
  kind: &BTreeMap<String, String>,
  target: &BTreeMap<String, String>,
  fb_kind: &BTreeMap<String, String>,
) -> String {
  let mut doc = String::new();
  for key in ["a", "b", "c"] {
    if fb_kind.get(key).map(String::as_str) == Some("lit") {
      doc.push_str(&format!("{key} = \"fb_{key}\"\n"));
    }
    match kind.get(key).map(String::as_str).unwrap_or("absent") {
      | "absent" => {},
      | "lit" => doc.push_str(&format!("{key} = \"top_{key}\"\n")),
      | "req" => {
        let t = target.get(key).map(String::as_str).unwrap_or("m");
        doc.push_str(&format!("{key} = ${{{t}}}\n"));
      },
      | "opt" => {
        let t = target.get(key).map(String::as_str).unwrap_or("m");
        doc.push_str(&format!("{key} = ${{?{t}}}\n"));
      },
      | other => panic!("unexpected kind `{other}`"),
    }
  }
  doc
}

/// What a partial resolve left of the reference to `path`, or the error that it returned.
fn partial_outcome(cfg: &Config, field: &str, path: &str, is_optional: bool) -> &'static str {
  match cfg.resolve_with(ResolveOptions::default().with_allow_unresolved(true)) {
    | Ok(partial) => match partial.root().get(field) {
      | None => "omitted",
      | Some(ConfigValue::Unresolved(Unresolved::Substitution { path: kept, optional, .. }))
        if kept.render() == path && *optional == is_optional =>
      {
        "asWritten"
      },
      | Some(ConfigValue::Unresolved(Unresolved::Substitution { .. })) => "rewritten",
      | Some(other) => panic!("`{field}` must stay a substitution, got {other:?}"),
    },
    | Err(ConfigError::BadPath { .. }) => "badPath",
    | Err(ConfigError::Cycle { .. }) => "cycle",
    | Err(other) => panic!("unexpected error of a partial resolve: {other:?}"),
  }
}

/// Resolves the document of every `runPartial*` step with its field `name = ${start.x}`, and
/// returns how often each outcome was seen.
fn replay_partial_traces(traces: &[ConfigValue]) -> Result<BTreeMap<&'static str, usize>, Mismatch> {
  let mut seen = BTreeMap::new();
  for (trace_index, trace) in traces.iter().enumerate() {
    for (step_index, state) in extract_states(trace).iter().enumerate() {
      let action = field_str(state, "mbt::actionTaken");
      if !action.starts_with("runPartial") {
        continue;
      }
      let reference = field_str_map(state, "reference");
      let (field, path, is_optional) =
        (&reference["name"], format!("{}.x", reference["start"]), reference["kind"] == "opt");
      let mut doc =
        build_hocon(&field_str_map(state, "kind"), &field_str_map(state, "target"), &field_str_map(state, "fbKind"));
      doc.push_str(&format!("{field} = ${{{}{path}}}\n", if is_optional { "?" } else { "" }));
      let cfg = Config::parse_str(&doc).unwrap_or_else(|e| panic!("parse `{doc}` failed: {e}"));

      let expected = match field_str(state, "phase") {
        | "partial" => reference["outcome"].as_str(),
        | _ => field_str(state, "errKind"),
      };
      let actual = partial_outcome(&cfg, field, &path, is_optional);
      if actual != expected {
        return Err(Mismatch {
          trace_index,
          step_index,
          action: action.to_owned(),
          field: "reference",
          expected: expected.to_owned(),
          actual: actual.to_owned(),
        });
      }
      *seen.entry(actual).or_default() += 1;
    }
  }
  Ok(seen)
}

/// The same graph of links, read one step below its keys: `0 = ${?<key>.x}` is resolved first, so its
/// lookup follows the links before any other field does. A literal is an object that has `x`.
fn build_path_lookup(
  key: &str,
  kind: &BTreeMap<String, String>,
  target: &BTreeMap<String, String>,
  fb_kind: &BTreeMap<String, String>,
) -> String {
  let mut doc = format!("0 = ${{?{key}.x}}\n");
  for line in build_hocon(kind, target, fb_kind).lines() {
    match line.split_once(" = \"") {
      | Some((name, text)) => doc.push_str(&format!("{name} = {{ x = \"{text} }}\n")),
      | None => doc.push_str(&format!("{line}\n")),
    }
  }
  doc
}

/// The class of a strict resolve: `none`, `unresolved` or `cycle`.
fn resolve_class(doc: &str) -> &'static str {
  match Config::parse_str(doc).unwrap_or_else(|e| panic!("parse `{doc}` failed: {e}")).resolve() {
    | Ok(_) => "none",
    | Err(ConfigError::UnresolvedSubstitution { .. }) => "unresolved",
    | Err(ConfigError::Cycle { .. }) => "cycle",
    | Err(other) => panic!("unexpected error variant for `{doc}`: {other:?}"),
  }
}

/// Whether required links alone lead from a key back to it.
fn has_required_cycle(kind: &BTreeMap<String, String>, target: &BTreeMap<String, String>) -> bool {
  let next = |key: &String| target.get(key).filter(|_| kind[key] == "req");
  kind.keys().any(|start| successors(next(start), |key| next(key)).take(kind.len()).any(|key| key == start))
}

/// The first key whose lookup below it does not end as the spec expects, with the class it got.
///
/// A document with a missing value may have a cycle of required links as well, and the lookup may meet
/// the other one of the two first. A budget counts other steps here. So neither is compared.
fn path_lookup_divergence(
  kind: &BTreeMap<String, String>,
  target: &BTreeMap<String, String>,
  fb_kind: &BTreeMap<String, String>,
  expected_err: &str,
) -> Option<(&'static str, &'static str)> {
  if !matches!(expected_err, "none" | "unresolved")
    || (expected_err == "unresolved" && has_required_cycle(kind, target))
  {
    return None;
  }
  ["a", "b", "c"]
    .into_iter()
    .map(|key| (key, resolve_class(&build_path_lookup(key, kind, target, fb_kind))))
    .find(|(_, actual)| *actual != expected_err)
}

/// The layers of `x`, and `y` with a layer of its own that refers to `x`.
fn build_append_hocon(layers: &[ConfigValue]) -> String {
  let mut doc = String::new();
  for (index, layer) in layers.iter().enumerate() {
    let place = index + 1;
    match layer {
      | ConfigValue::String(layer, _) if layer == "base" => doc.push_str(&format!("x = [{place}]\n")),
      | ConfigValue::String(layer, _) if layer == "append" => doc.push_str(&format!("x += {place}\n")),
      | ConfigValue::String(layer, _) if layer == "through" => doc.push_str(&format!("x = ${{?y}} [{place}]\n")),
      | other => panic!("unexpected layer `{other:?}`"),
    }
  }
  if !layers.is_empty() {
    doc.push_str("y = [8]\ny = ${?x} [9]\n");
  }
  doc
}

fn elements(items: &[ConfigValue]) -> String {
  let mut texts = Vec::new();
  for item in items {
    texts.push(match item {
      | ConfigValue::Object(_) => bigint(item).to_string(),
      | ConfigValue::Int(number, _) => number.to_string(),
      | other => panic!("unexpected element {other:?}"),
    });
  }
  texts.join(",")
}

fn replay_traces(traces: &[ConfigValue]) -> Result<usize, Mismatch> {
  let mut resolved_checks = 0usize;
  for (trace_index, trace) in traces.iter().enumerate() {
    for (step_index, state) in extract_states(trace).iter().enumerate() {
      let action = field_str(state, "mbt::actionTaken");
      let phase = field_str(state, "phase");
      if action != "runResolve" {
        continue;
      }
      resolved_checks += 1;
      let kind = field_str_map(state, "kind");
      let target = field_str_map(state, "target");
      let fb_kind = field_str_map(state, "fbKind");
      let expected_err = field_str(state, "errKind");
      let expected_resolved = field_str_map(state, "resolvedKeys");
      let budget_limit = field_bigint(state, "budgetLimit");

      let layers = field_list(state, "layers");
      let doc = build_hocon(&kind, &target, &fb_kind) + &build_append_hocon(layers);
      let cfg = Config::parse_str(&doc).unwrap_or_else(|e| panic!("parse `{doc}` failed: {e}"));

      let options = ResolveOptions::default().with_max_depth(DEPTH_LIMIT);
      let options = if expected_err == "budget" { options.with_max_steps(budget_limit) } else { options };
      let outcome = cfg.resolve_with(options);

      match outcome {
        | Ok(resolved) => {
          if phase != "resolved" {
            return Err(Mismatch {
              trace_index,
              step_index,
              action: action.to_owned(),
              field: "phase",
              expected: phase.to_owned(),
              actual: "resolved".to_owned(),
            });
          }
          for key in ["a", "b", "c"] {
            let actual_state = if resolved.has_path(key).expect("has_path") {
              let val = resolved.get_string(key).expect("get_string");
              if val == format!("fb_{key}") {
                "fb"
              } else {
                "top"
              }
            } else {
              "absent"
            };
            let expected_state = expected_resolved.get(key).map(String::as_str).unwrap_or("absent");
            if actual_state != expected_state {
              return Err(Mismatch {
                trace_index,
                step_index,
                action: action.to_owned(),
                field: "resolvedKeys",
                expected: format!("{key}={expected_state}"),
                actual: format!("{key}={actual_state}"),
              });
            }
          }
          for (key, field) in [("x", "xs"), ("y", "ys")] {
            let expected = elements(field_list(state, field));
            let actual =
              if layers.is_empty() { String::new() } else { elements(&resolved.get_list(key).expect("a list")) };
            if actual != expected {
              return Err(Mismatch { trace_index, step_index, action: action.to_owned(), field, expected, actual });
            }
          }
        },
        | Err(err) => {
          if phase != "error" {
            return Err(Mismatch {
              trace_index,
              step_index,
              action: action.to_owned(),
              field: "phase",
              expected: phase.to_owned(),
              actual: "error".to_owned(),
            });
          }
          let actual_err = match err {
            | ConfigError::Cycle { .. } => "cycle",
            | ConfigError::UnresolvedSubstitution { .. } => "unresolved",
            | ConfigError::ExpansionExceeded { limit } if limit == DEPTH_LIMIT as u64 => "depth",
            | ConfigError::ExpansionExceeded { .. } => "budget",
            | other => panic!("unexpected error variant during MBT replay: {other:?}"),
          };
          if actual_err != expected_err {
            return Err(Mismatch {
              trace_index,
              step_index,
              action: action.to_owned(),
              field: "errKind",
              expected: expected_err.to_owned(),
              actual: actual_err.to_owned(),
            });
          }
        },
      }

      if let Some((key, actual)) = path_lookup_divergence(&kind, &target, &fb_kind, expected_err) {
        return Err(Mismatch {
          trace_index,
          step_index,
          action: action.to_owned(),
          field: "errKind",
          expected: format!("{expected_err} for a lookup below {key}"),
          actual: actual.to_owned(),
        });
      }
    }
  }
  Ok(resolved_checks)
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_matches_quint_spec() {
  let (checks, partial) = run_mbt(
    SPEC,
    walks("init", POSITIVE_SAMPLES),
    "config_resolution_mbt_test::config_resolution_matches_quint_spec",
    |traces| Ok::<_, Mismatch>((replay_traces(traces)?, replay_partial_traces(traces)?)),
  )
  .expect("positive traces must match");
  assert!(checks > 0, "expected at least one runResolve step in positive traces");
  assert!(
    partial.contains_key("asWritten") && partial.contains_key("omitted"),
    "expected both outcomes of a partial resolve in positive traces, got {partial:?}"
  );

  let (link_checks, link_partial) = run_mbt(
    SPEC,
    link_walks("initLinks"),
    "config_resolution_mbt_test::config_resolution_matches_quint_spec",
    |traces| Ok::<_, Mismatch>((replay_traces(traces)?, replay_partial_traces(traces)?)),
  )
  .expect("traces of links only must match");
  assert!(link_checks > 0, "expected at least one runResolve step in traces of links only");
  assert!(
    link_partial.contains_key("asWritten") && link_partial.contains_key("omitted"),
    "expected both outcomes of a partial resolve in traces of links only, got {link_partial:?}"
  );

  let self_reference_checks = run_mbt(
    SPEC,
    self_reference_walks("init"),
    "config_resolution_mbt_test::config_resolution_matches_quint_spec",
    |traces| {
      let reads_below = traces.iter().flat_map(extract_states).any(|state| {
        field_str(state, "phase") == "resolved"
          && field_str_map(state, "kind")["a"] == "req"
          && field_str_map(state, "target")["a"] == "a"
      });
      assert!(reads_below, "the walks resolve `a = ${{a}}` over a lower layer");
      replay_traces(traces)
    },
  )
  .expect("traces of self-references must match");
  assert!(self_reference_checks > 0, "expected at least one runResolve step in traces of self-references");
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_rejects_skip_cycle_check() {
  let mismatch = run_mbt(
    SPEC,
    walks("initSkipCycleCheck", MUTANT_SAMPLES),
    "config_resolution_mbt_test::config_resolution_rejects_skip_cycle_check",
    replay_traces,
  )
  .expect_err("skipCycleCheck mutant must diverge from Config::resolve");
  assert_eq!(mismatch.action, "runResolve");
  assert_eq!(mismatch.field, "errKind");
  assert_eq!(mismatch.expected, "unresolved");
  assert_eq!(mismatch.actual, "cycle");
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_rejects_optional_missing_fails() {
  let mismatch = run_mbt(
    SPEC,
    walks("initOptionalMissingFails", MUTANT_SAMPLES),
    "config_resolution_mbt_test::config_resolution_rejects_optional_missing_fails",
    replay_traces,
  )
  .expect_err("optionalMissingFails mutant must diverge from Config::resolve");
  assert_eq!(mismatch.action, "runResolve");
  assert_eq!(mismatch.field, "phase");
  assert_eq!(mismatch.expected, "error");
  assert_eq!(mismatch.actual, "resolved");
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_rejects_reverse_merge_order() {
  let mismatch = run_mbt(
    SPEC,
    walks("initReverseMergeOrder", MUTANT_SAMPLES),
    "config_resolution_mbt_test::config_resolution_rejects_reverse_merge_order",
    replay_traces,
  )
  .expect_err("reverseMergeOrder mutant must diverge from Config::resolve");
  assert_eq!(mismatch.action, "runResolve");
  assert!(
    mismatch.field == "resolvedKeys" || mismatch.field == "phase",
    "expected merge-order divergence on resolvedKeys or phase, got {mismatch:?}"
  );
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_rejects_rewritten_reference() {
  let mismatch = run_mbt(
    SPEC,
    step_walks("stepRewriting"),
    "config_resolution_mbt_test::config_resolution_rejects_rewritten_reference",
    replay_partial_traces,
  )
  .expect_err("a reference joined with an undefined path must diverge from Config::resolve_with");
  assert_eq!(mismatch.action, "runPartialRewriting");
  assert_eq!(mismatch.field, "reference");
  assert_eq!(mismatch.expected, "rewritten");
  assert_eq!(mismatch.actual, "asWritten");
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_rejects_growing_reference() {
  let mismatch = run_mbt(
    SPEC,
    step_walks("stepGrowing"),
    "config_resolution_mbt_test::config_resolution_rejects_growing_reference",
    replay_partial_traces,
  )
  .expect_err("a reference that grows on its way back must diverge from Config::resolve_with");
  assert_eq!(mismatch.action, "runPartialGrowing");
  assert_eq!(mismatch.field, "reference");
  assert_eq!(mismatch.expected, "badPath");
  assert_eq!(mismatch.actual, "asWritten");
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_rejects_optional_link_keeps_cycle() {
  let mismatch = run_mbt(
    SPEC,
    link_walks("initOptionalLinkKeepsCycle"),
    "config_resolution_mbt_test::config_resolution_rejects_optional_link_keeps_cycle",
    replay_traces,
  )
  .expect_err("optionalLinkKeepsCycle mutant must diverge from Config::resolve");
  assert_eq!(mismatch.action, "runResolve");
  assert_eq!(mismatch.field, "errKind");
  assert_eq!(mismatch.expected, "cycle");
  assert_eq!(mismatch.actual, "unresolved");
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_rejects_self_reference_reads_current_value() {
  let mismatch = run_mbt(
    SPEC,
    self_reference_walks("initSelfReferenceReadsCurrentValue"),
    "config_resolution_mbt_test::config_resolution_rejects_self_reference_reads_current_value",
    replay_traces,
  )
  .expect_err("selfReferenceReadsCurrentValue mutant must diverge from Config::resolve");
  assert_eq!((mismatch.action.as_str(), mismatch.field), ("runResolve", "phase"));
  assert_eq!((mismatch.expected.as_str(), mismatch.actual.as_str()), ("error", "resolved"));
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_append_matches_quint_spec() {
  let checks = run_mbt(
    SPEC,
    walks("initAppend", POSITIVE_SAMPLES),
    "config_resolution_mbt_test::config_append_matches_quint_spec",
    |traces| {
      let outcomes = |wanted: &str| {
        traces.iter().flat_map(extract_states).filter(|state| field_str(state, "errKind") == wanted).count()
      };
      assert!(outcomes("depth") > 0, "the walks reach the depth limit");
      replay_traces(traces)
    },
  )
  .expect("append traces must match");
  assert!(checks > 0, "expected at least one runResolve step in append traces");
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_rejects_append_drops_below() {
  let mismatch = run_mbt(
    SPEC,
    walks("initAppendDropsBelow", MUTANT_SAMPLES),
    "config_resolution_mbt_test::config_resolution_rejects_append_drops_below",
    replay_traces,
  )
  .expect_err("appendDropsBelow mutant must diverge from Config::resolve");
  assert_eq!((mismatch.action.as_str(), mismatch.field), ("runResolve", "xs"));
  assert!(mismatch.actual.ends_with(&format!(",{}", mismatch.expected)), "the lower layers are missing: {mismatch:?}");
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_rejects_innermost_look_back() {
  let mismatch = run_mbt(
    SPEC,
    walks("initInnermostLookBack", MUTANT_SAMPLES),
    "config_resolution_mbt_test::config_resolution_rejects_innermost_look_back",
    replay_traces,
  )
  .expect_err("innermostLookBack mutant must diverge from Config::resolve");
  assert_eq!((mismatch.action.as_str(), mismatch.field), ("runResolve", "xs"));
  assert!(mismatch.expected.starts_with("9,"), "`y` read nothing below `x`: {mismatch:?}");
  assert!(mismatch.actual.ends_with(&format!(",{}", mismatch.expected)), "the lower layers are missing: {mismatch:?}");
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_rejects_no_depth_limit() {
  let mismatch = run_mbt(
    SPEC,
    walks("initNoDepthLimit", MUTANT_SAMPLES),
    "config_resolution_mbt_test::config_resolution_rejects_no_depth_limit",
    replay_traces,
  )
  .expect_err("noDepthLimit mutant must diverge from Config::resolve");
  assert_eq!((mismatch.action.as_str(), mismatch.field), ("runResolve", "phase"));
  assert_eq!((mismatch.expected.as_str(), mismatch.actual.as_str()), ("resolved", "error"));
}

fn replay_object_traces(traces: &[ConfigValue]) -> Result<(bool, bool), Mismatch> {
  let mut later = false;
  let mut supplied = false;
  for (trace_index, trace) in traces.iter().enumerate() {
    for (step_index, state) in extract_states(trace).iter().enumerate() {
      let action = field_str(state, "mbt::actionTaken");
      if action != "runObject" {
        continue;
      }
      let kind = field_str_map(state, "kind");
      let fallback = field_str_map(state, "fbKind")["a"] == "lit";
      let mut doc = String::new();
      if fallback {
        doc.push_str("a.x = lower\n");
      }
      doc.push_str("a = ${b}\n");
      if kind["a"] == "lit" {
        doc.push_str("a.x = upper\n");
        later |= !fallback && kind["b"] != "lit";
      }
      if kind["b"] == "lit" {
        doc.push_str("b.x = middle\n");
        supplied |= fallback && kind["a"] != "lit";
      }
      doc.push_str("b.y = ${a.x}");
      let expected = field_str_map(state, "resolvedKeys");
      let resolved = Config::parse_str(&doc).expect("valid object layers").resolve();
      for field in ["a.x", "a.y", "b.y"] {
        let actual = match &resolved {
          | Ok(config) => config.get_string(field).expect("resolved child"),
          | Err(err) => format!("{err:?}"),
        };
        if actual != expected[field] {
          return Err(Mismatch {
            trace_index,
            step_index,
            action: action.to_owned(),
            field,
            expected: expected[field].clone(),
            actual,
          });
        }
      }
    }
  }
  Ok((later, supplied))
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_matches_object_lookups() {
  let (later, supplied) = run_mbt(
    SPEC,
    object_walks("init"),
    "config_resolution_mbt_test::config_resolution_matches_object_lookups",
    replay_object_traces,
  )
  .expect("object children must read the final value");
  assert!(later, "a later definition supplies the only value of a.x");
  assert!(supplied, "the referenced object overrides the earlier a.x");
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_rejects_child_looks_back() {
  let mismatch = run_mbt(
    SPEC,
    object_walks("initChildLooksBack"),
    "config_resolution_mbt_test::config_resolution_rejects_child_looks_back",
    replay_object_traces,
  )
  .expect_err("a child that looks back must diverge");
  assert_eq!((mismatch.action.as_str(), mismatch.field), ("runObject", "a.y"));
  assert!(matches!(mismatch.expected.as_str(), "lower" | "missing"), "wrong look-back value {mismatch:?}");
  assert!(matches!(mismatch.actual.as_str(), "upper" | "middle"), "wrong final value {mismatch:?}");
}

/// The document of a `runAnyList` step, whose field `at` holds what the reference inside of `container` read.
struct ListDocument {
  hocon: String,
  at: &'static str,
  /// The elements at `at` that stand before the one of the reference.
  before: usize,
}

fn build_list_hocon(container: &str, reference: &str, reads_child: bool, has_lower: bool) -> ListDocument {
  let mut hocon = String::new();
  if has_lower {
    hocon.push_str(match (container, reads_child) {
      | (_, true) => "a = {k = lower}\n",
      | ("aroundList" | "aroundObject", _) => "a.x = lower\n",
      | _ => "a = [lower]\n",
    });
  }
  let (at, before) = if container == "own" { ("a", usize::from(has_lower)) } else { ("b", 0) };
  hocon.push_str(&match container {
    | "list" => format!("a = ${{b}}\nb = [{reference}]\n"),
    | "nested" => format!("a = ${{b}}\nb = [[{reference}]]\n"),
    | "own" => format!("a = ${{?a}} [{reference}]\n"),
    | "aroundList" => format!("a.x = ${{b}}\nb = [{reference}]\n"),
    | "aroundObject" => format!("a.x = ${{b}}\nb = {{y = {reference}}}\n"),
    | other => panic!("unexpected container `{other}`"),
  });
  if reads_child {
    hocon.push_str("a = {k = upper}\n");
  }
  ListDocument { hocon, at, before }
}

/// The text that a value holds at any depth.
fn text_inside(value: &ConfigValue) -> Option<&str> {
  match value {
    | ConfigValue::String(text, _) => Some(text),
    | ConfigValue::List(items, _) => items.iter().find_map(text_inside),
    | ConfigValue::Object(object) => object.entries().values().find_map(text_inside),
    | other => panic!("unexpected value {other:?}"),
  }
}

/// What the reference of `document` read: a text, `missing`, `cycle`, or `unresolved`.
fn read_inside(document: &ListDocument) -> String {
  let config = Config::parse_str(&document.hocon).unwrap_or_else(|e| panic!("parse `{}` failed: {e}", document.hocon));
  match config.resolve() {
    | Ok(resolved) => {
      let text = match resolved.root().get(document.at) {
        | Some(ConfigValue::List(items, _)) => items.iter().skip(document.before).find_map(text_inside),
        | Some(object) => text_inside(object),
        | None => panic!("`{}` has no `{}`", document.hocon, document.at),
      };
      text.unwrap_or("missing").to_owned()
    },
    | Err(ConfigError::Cycle { .. }) => "cycle".to_owned(),
    | Err(ConfigError::UnresolvedSubstitution { .. }) => "unresolved".to_owned(),
    | Err(other) => panic!("unexpected error for `{}`: {other:?}", document.hocon),
  }
}

/// Resolves the document of every `runAnyList` step, and returns every pair of a container and what was read in it.
fn replay_list_traces(traces: &[ConfigValue]) -> Result<BTreeSet<(String, String)>, Mismatch> {
  let mut seen = BTreeSet::new();
  for (trace_index, trace) in traces.iter().enumerate() {
    for (step_index, state) in extract_states(trace).iter().enumerate() {
      let action = field_str(state, "mbt::actionTaken");
      if action != "runAnyList" {
        continue;
      }
      let reference = field_str_map(state, "reference");
      let mark = if reference["kind"] == "opt" { "?" } else { "" };
      let document = build_list_hocon(
        &reference["name"],
        &format!("${{{mark}{}}}", reference["start"]),
        reference["start"] == "a.k",
        field_str_map(state, "fbKind")["a"] == "lit",
      );
      let expected = reference["outcome"].clone();
      let actual = read_inside(&document);
      if actual != expected {
        return Err(Mismatch {
          trace_index,
          step_index,
          action: action.to_owned(),
          field: if reference["name"] == "own" { "own list" } else { "referenced container" },
          expected,
          actual,
        });
      }
      seen.insert((reference["name"].clone(), actual));
    }
  }
  Ok(seen)
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_matches_list_lookups() {
  let seen = run_mbt(
    SPEC,
    list_walks("init"),
    "config_resolution_mbt_test::config_resolution_matches_list_lookups",
    replay_list_traces,
  )
  .expect("a referenced list must read the final value, and an appended one the layers below");
  for (container, outcomes) in [
    ("list", &["cycle", "missing", "upper"][..]),
    ("nested", &["cycle", "missing", "upper"]),
    ("own", &["cycle", "missing", "lower"]),
    ("aroundList", &["cycle", "missing"]),
    ("aroundObject", &["cycle", "missing"]),
  ] {
    for outcome in outcomes {
      assert!(seen.contains(&(container.to_owned(), (*outcome).to_owned())), "no {outcome} in {container}: {seen:?}");
    }
  }
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_rejects_list_looks_back() {
  let mismatch = run_mbt(
    SPEC,
    list_walks("initListLooksBack"),
    "config_resolution_mbt_test::config_resolution_rejects_list_looks_back",
    replay_list_traces,
  )
  .expect_err("a referenced list that looks back must diverge");
  assert_eq!((mismatch.action.as_str(), mismatch.field), ("runAnyList", "referenced container"));
  assert_eq!(mismatch.expected, "lower");
  assert!(matches!(mismatch.actual.as_str(), "cycle" | "missing" | "upper"), "wrong final value {mismatch:?}");
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_rejects_own_list_reads_final() {
  let mismatch = run_mbt(
    SPEC,
    list_walks("initOwnListReadsFinal"),
    "config_resolution_mbt_test::config_resolution_rejects_own_list_reads_final",
    replay_list_traces,
  )
  .expect_err("an appended list that does not look back must diverge");
  assert_eq!((mismatch.action.as_str(), mismatch.field), ("runAnyList", "own list"));
  assert!(matches!(mismatch.expected.as_str(), "cycle" | "missing"), "wrong mutant value {mismatch:?}");
  assert_eq!(mismatch.actual, "lower");
}

/// `reference` goes through the child `k` of the object that the layer `a = ${b}` refers to. The spec describes each
/// `reader`.
fn build_path_hocon(reader: &str, mark: &str, has_lower: bool, in_object: bool, has_upper: bool) -> String {
  let mut doc = String::new();
  if has_lower {
    doc.push_str("a.j.z = lower\n");
  }
  if reader == "itself" {
    return doc + &format!("a = ${{{mark}b.k.z}}\nb.k = ${{?a.j}}");
  }
  let object = if reader == "hops" { "d" } else { "b" };
  doc.push_str(&match reader {
    | "direct" => format!("0 = ${{{mark}a.k.z}}\n"),
    | "behind" => format!("0 = ${{{mark}c.z}}\nc = ${{a.k}}\n"),
    | "hops" => format!("0 = ${{{mark}a.k.z}}\nb = ${{d}}\n"),
    | other => panic!("unexpected reader `{other}`"),
  });
  doc.push_str("a = ${b}\n");
  if has_upper {
    doc.push_str("a.j.z = upper\n");
  }
  if in_object {
    doc.push_str(&format!("{object}.j.z = middle\n"));
  }
  doc + &format!("{object}.k = ${{a.j}}")
}

/// Compares what the path reads, and then the fields on its way. Returns every reader with what it has read.
fn replay_path_traces(traces: &[ConfigValue]) -> Result<BTreeSet<(String, String)>, Mismatch> {
  let mut seen = BTreeSet::new();
  for (trace_index, trace) in traces.iter().enumerate() {
    for (step_index, state) in extract_states(trace).iter().enumerate() {
      let action = field_str(state, "mbt::actionTaken");
      if action != "runAnyPath" {
        continue;
      }
      let reference = field_str_map(state, "reference");
      let kind = field_str_map(state, "kind");
      let document = build_path_hocon(
        &reference["name"],
        if reference["kind"] == "opt" { "?" } else { "" },
        field_str_map(state, "fbKind")["a"] == "lit",
        kind["b"] == "lit",
        kind["a"] == "lit",
      );
      let resolved = Config::parse_str(&document).expect("valid document").resolve();
      let read = |path: &str| match &resolved {
        | Ok(config) if config.has_path(path).expect("a path") => config.get_string(path).expect("a string"),
        | Ok(_) => "missing".to_owned(),
        | Err(ConfigError::UnresolvedSubstitution { .. }) => "unresolved".to_owned(),
        | Err(error) => format!("{error:?}"),
      };
      let is_itself = reference["name"] == "itself";
      let keys = field_str_map(state, "resolvedKeys");
      let mut fields = vec![(if is_itself { "itself" } else { "path" }, &reference["start"], &reference["outcome"])];
      if !is_itself {
        fields.extend(keys.iter().map(|(path, value)| ("resolvedKeys", path, value)));
      }
      for (field, path, expected) in fields {
        let (expected, actual) = (expected.clone(), read(path));
        if actual != expected {
          return Err(Mismatch { trace_index, step_index, action: action.to_owned(), field, expected, actual });
        }
      }
      seen.insert((reference["name"].clone(), reference["outcome"].clone()));
    }
  }
  Ok(seen)
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_matches_path_lookups() {
  let seen = run_mbt(
    SPEC,
    path_walks("init"),
    "config_resolution_mbt_test::config_resolution_matches_path_lookups",
    replay_path_traces,
  )
  .expect("a path must read the final value, and the path of a field itself the layers below");
  for (reader, outcomes) in [
    ("direct", &["upper", "middle", "lower"][..]),
    ("behind", &["upper", "middle", "lower"]),
    ("hops", &["upper", "middle", "lower"]),
    ("itself", &["lower", "missing", "unresolved"]),
  ] {
    for outcome in outcomes {
      assert!(seen.contains(&(reader.to_owned(), (*outcome).to_owned())), "no {outcome} for {reader}: {seen:?}");
    }
  }
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_rejects_path_looks_back() {
  let mismatch = run_mbt(
    SPEC,
    path_walks("initPathLooksBack"),
    "config_resolution_mbt_test::config_resolution_rejects_path_looks_back",
    replay_path_traces,
  )
  .expect_err("a path that looks back from a layer behind it must diverge");
  assert_eq!((mismatch.action.as_str(), mismatch.field), ("runAnyPath", "path"));
  assert_eq!(mismatch.expected, "lower");
  assert!(matches!(mismatch.actual.as_str(), "upper" | "middle"), "wrong final value {mismatch:?}");
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_rejects_path_forgets_field() {
  let mismatch = run_mbt(
    SPEC,
    path_walks("initPathForgetsField"),
    "config_resolution_mbt_test::config_resolution_rejects_path_forgets_field",
    replay_path_traces,
  )
  .expect_err("a path that hides the field it belongs to must diverge");
  assert_eq!((mismatch.action.as_str(), mismatch.field), ("runAnyPath", "itself"));
  assert!(matches!(mismatch.expected.as_str(), "missing" | "unresolved"), "wrong mutant value {mismatch:?}");
  assert_eq!(mismatch.actual, "lower");
}

/// The entry `l` of the object that is the value of `a` refers to `a.l`. The spec describes each `shape`.
fn build_entry_hocon(shape: &str, start: &str, mark: &str, has_lower: bool) -> String {
  let mut doc = String::new();
  if !start.is_empty() {
    doc.push_str(&format!("0 = ${{{start}}}\n"));
  }
  if has_lower {
    doc.push_str("a.l = [1]\n");
  }
  let object = format!("{{l = ${{{mark}a.l}} [2]}}");
  doc
    + &match shape {
      | "direct" => format!("a = ${{b}}\nb = {object}"),
      | "hops" => format!("a = ${{b}}\nb = ${{c}}\nc = {object}"),
      | "object" => format!("a = ${{b}} {{m = 1}}\nb = {object}"),
      | "own" => format!("a = {object}\na = ${{a}} {{m = 1}}"),
      | other => panic!("unexpected shape `{other}`"),
    }
}

#[derive(Debug, Default)]
struct EntryCoverage {
  outcomes: BTreeSet<(String, String, String)>,
  /// Whether a lower entry existed when the optional lookup reached the required operand first.
  required_operand: BTreeSet<bool>,
}

/// Compares the entry of `a` and then the one of `b`, including which lookups close a cycle.
fn replay_entry_traces(traces: &[ConfigValue]) -> Result<EntryCoverage, Mismatch> {
  let mut seen = EntryCoverage::default();
  for (trace_index, trace) in traces.iter().enumerate() {
    for (step_index, state) in extract_states(trace).iter().enumerate() {
      let action = field_str(state, "mbt::actionTaken");
      if action != "runAnyEntry" {
        continue;
      }
      let reference = field_str_map(state, "reference");
      let (shape, start) = (&reference["name"], &reference["start"]);
      let mark = if reference["kind"] == "opt" { "?" } else { "" };
      let has_lower = field_str_map(state, "fbKind")["a"] == "lit";
      let document = build_entry_hocon(shape, start, mark, has_lower);
      let resolved = Config::parse_str(&document).expect("valid document").resolve();
      let read = |path: &str| match &resolved {
        | Ok(config) => config.get_int_list(path).map_or_else(
          |error| format!("{error:?}"),
          |items| items.iter().map(i32::to_string).collect::<Vec<_>>().join(","),
        ),
        | Err(ConfigError::Cycle { .. }) => "cycle".to_owned(),
        | Err(error) => format!("{error:?}"),
      };
      let expect = |field: &str| match reference["outcome"].as_str() {
        | "value" => elements(field_list(state, field)),
        | outcome => outcome.to_owned(),
      };
      let mut fields = vec![("xs", "a.l")];
      if shape != "own" {
        fields.push(("ys", "b.l"));
      }
      for (field, path) in fields {
        let (expected, actual) = (expect(field), read(path));
        if actual != expected {
          return Err(Mismatch { trace_index, step_index, action: action.to_owned(), field, expected, actual });
        }
      }
      if !start.is_empty() {
        let (expected, actual) = (expect("xs"), read("0"));
        if actual != expected {
          return Err(Mismatch {
            trace_index,
            step_index,
            action: action.to_owned(),
            field: "start",
            expected,
            actual,
          });
        }
      }
      let outcome = expect("xs");
      if shape == "object" && start == "b.l" && mark == "?" && outcome == "cycle" {
        seen.required_operand.insert(has_lower);
      }
      seen.outcomes.insert((shape.clone(), start.clone(), outcome));
    }
  }
  Ok(seen)
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_matches_entries_of_referenced_objects() {
  let seen = run_mbt(
    SPEC,
    entry_walks("init"),
    "config_resolution_mbt_test::config_resolution_matches_entries_of_referenced_objects",
    replay_entry_traces,
  )
  .expect("an entry of a referenced object must read the layer below once");
  assert_eq!(seen.required_operand, BTreeSet::from([false, true]), "the required operand must close both cycles");
  for shape in ["direct", "hops", "object", "own"] {
    for start in ["", "a.l", "b.l"] {
      let outcomes = match (shape, start) {
        | ("own", "b.l") => continue,
        | ("object", "b.l") => &["cycle"][..],
        | (_, "b.l") => &["2", "cycle"],
        | _ => &["1,2", "2", "cycle"],
      };
      for outcome in outcomes {
        let walk = (shape.to_owned(), start.to_owned(), (*outcome).to_owned());
        assert!(seen.outcomes.contains(&walk), "no {walk:?}: {seen:?}");
      }
    }
  }
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_rejects_entry_drops_required() {
  let mismatch = run_mbt(
    SPEC,
    entry_walks("initEntryDropsRequired"),
    "config_resolution_mbt_test::config_resolution_rejects_entry_drops_required",
    replay_entry_traces,
  )
  .expect_err("an optional lookup that hides the required operand's cycle must diverge");
  assert_eq!((mismatch.action.as_str(), mismatch.field), ("runAnyEntry", "xs"));
  assert_eq!((mismatch.expected.as_str(), mismatch.actual.as_str()), ("2", "cycle"));
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_rejects_entry_appends_twice() {
  let mismatch = run_mbt(
    SPEC,
    entry_walks("initEntryAppendsTwice"),
    "config_resolution_mbt_test::config_resolution_rejects_entry_appends_twice",
    replay_entry_traces,
  )
  .expect_err("an entry that reads itself as its lower value must diverge");
  assert_eq!((mismatch.action.as_str(), mismatch.field), ("runAnyEntry", "xs"));
  assert_eq!(mismatch.expected, format!("{},2", mismatch.actual), "the element is there twice");
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_rejects_entry_loses_below() {
  let mismatch = run_mbt(
    SPEC,
    entry_walks("initEntryLosesBelow"),
    "config_resolution_mbt_test::config_resolution_rejects_entry_loses_below",
    replay_entry_traces,
  )
  .expect_err("an entry that loses its lower value must diverge");
  assert_eq!((mismatch.action.as_str(), mismatch.field), ("runAnyEntry", "xs"));
  assert_eq!((mismatch.expected.as_str(), mismatch.actual.as_str()), ("2", "1,2"));
}

/// The field `reader` reads the entry `x` behind a self-reference of `a`. The spec describes each `route`.
fn build_stacks_hocon(route: &str, reader: &str, mark: &str, has_others: bool) -> String {
  let reference = |path: &str| format!("${{{mark}{path}}}");
  let with_layer = |layer: &str, field: &str| {
    if has_others {
      format!("{layer}\n{field}\n")
    } else {
      format!("{field}\n")
    }
  };
  let a = format!("a = {}\n", reference("a"));
  let b = with_layer("b.x.z = 3", &format!("b = {}", reference("a")));
  let (path, fields) = match route {
    | "itself" => ("a.x", a),
    | "twice" => ("a.x", format!("{a}a.y.k += 2\n{a}")),
    | "direct" => ("b.x", a + &b),
    | "hops" => ("c.x", a + &b + &with_layer("c.x.w = 4", &format!("c = {}", reference("b")))),
    | "concat" => {
      let object = if has_others { "{x.z = 3} " } else { "" };
      ("b.x", a + &format!("b = {object}{}\n", reference("a")))
    },
    | "behind" => ("a.x", format!("a = {}\n", reference("b")) + &b),
    | other => panic!("unexpected route `{other}`"),
  };
  format!("{reader} = {}\na.x.k += 1\n{fields}", reference(path))
}

/// Compares the elements that the reader has, and then the keys of the other fields. Returns every route with whether
/// the other fields have layers.
fn replay_stacks_traces(traces: &[ConfigValue]) -> Result<BTreeSet<(String, bool)>, Mismatch> {
  let mut seen = BTreeSet::new();
  for (trace_index, trace) in traces.iter().enumerate() {
    for (step_index, state) in extract_states(trace).iter().enumerate() {
      let action = field_str(state, "mbt::actionTaken");
      if action != "runAnyStacks" {
        continue;
      }
      let reference = field_str_map(state, "reference");
      let (route, reader) = (&reference["name"], &reference["start"]);
      let mark = if reference["kind"] == "opt" { "?" } else { "" };
      let has_others = field_str_map(state, "fbKind")["b"] == "lit";
      let document = build_stacks_hocon(route, reader, mark, has_others);
      let resolved = Config::parse_str(&document).expect("valid document").resolve();
      let entry = |key: &str| match &resolved {
        | Ok(config) if config.has_path(&format!("{reader}.{key}")).expect("valid path") => "there".to_owned(),
        | Ok(_) => "missing".to_owned(),
        | Err(error) => format!("{error:?}"),
      };
      let read = match &resolved {
        | Ok(config) => config.get_int_list(&format!("{reader}.k")).map_or_else(
          |error| format!("{error:?}"),
          |items| items.iter().map(i32::to_string).collect::<Vec<_>>().join(","),
        ),
        | Err(error) => format!("{error:?}"),
      };
      let keys = field_str_map(state, "resolvedKeys");
      for (field, expected, actual) in [
        ("xs", elements(field_list(state, "xs")), read),
        ("x.z", keys["x.z"].clone(), entry("z")),
        ("x.w", keys["x.w"].clone(), entry("w")),
      ] {
        if actual != expected {
          return Err(Mismatch { trace_index, step_index, action: action.to_owned(), field, expected, actual });
        }
      }
      seen.insert((route.clone(), has_others));
    }
  }
  Ok(seen)
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_matches_stacks_of_self_references() {
  let seen = run_mbt(
    SPEC,
    stack_walks("init"),
    "config_resolution_mbt_test::config_resolution_matches_stacks_of_self_references",
    replay_stacks_traces,
  )
  .expect("a self-reference must end the merge stack of its own field alone");
  let mut walks = vec![("itself".to_owned(), false), ("twice".to_owned(), false)];
  for route in ["direct", "hops", "concat", "behind"] {
    walks.extend([(route.to_owned(), false), (route.to_owned(), true)]);
  }
  assert_eq!(seen, walks.into_iter().collect());
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_rejects_exhaustion_leaks() {
  let mismatch = run_mbt(
    SPEC,
    stack_walks("initExhaustionLeaks"),
    "config_resolution_mbt_test::config_resolution_rejects_exhaustion_leaks",
    replay_stacks_traces,
  )
  .expect_err("a self-reference that ends the stack of another field must diverge");
  assert_eq!((mismatch.action.as_str(), mismatch.field), ("runAnyStacks", "x.z"));
  assert_eq!((mismatch.expected.as_str(), mismatch.actual.as_str()), ("missing", "there"));
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_rejects_exhaustion_ignored() {
  let mismatch = run_mbt(
    SPEC,
    stack_walks("initExhaustionIgnored"),
    "config_resolution_mbt_test::config_resolution_rejects_exhaustion_ignored",
    replay_stacks_traces,
  )
  .expect_err("a self-reference that does not end its own stack must diverge");
  assert_eq!((mismatch.action.as_str(), mismatch.field), ("runAnyStacks", "xs"));
  assert_eq!((mismatch.expected.as_str(), mismatch.actual.as_str()), ("1,1", "1"), "the element is there twice");
}

/// The earlier append and the competing object become observable together when `0` reads `a.k`.
fn replay_conflicting_append(traces: &[ConfigValue]) -> Result<usize, Mismatch> {
  let mut checked = 0;
  for (trace_index, trace) in traces.iter().enumerate() {
    for (step_index, state) in extract_states(trace).iter().enumerate() {
      let action = field_str(state, "mbt::actionTaken");
      if action != "runConflictingAppend" {
        continue;
      }
      let mut document = String::from("0 = ${a.k}");
      for (index, layer) in field_list(state, "layers").iter().enumerate() {
        match layer {
          | ConfigValue::String(kind, _) if kind == "append" => document.push_str(&format!(", a.k += {}", index + 1)),
          | other => panic!("unexpected layer {other:?}"),
        }
      }
      let sibling = elements(field_list(state, "ys"));
      document.push_str(&format!(", a = {{k += {sibling}}} ${{a}}"));
      let resolved = Config::parse_str(&document).expect("valid document").resolve().expect("resolvable appends");
      let read = resolved.get_int_list("0").expect("the reader must see a list");
      let actual = read.iter().map(i32::to_string).collect::<Vec<_>>().join(",");
      let expected = elements(field_list(state, "xs"));
      if actual != expected {
        return Err(Mismatch { trace_index, step_index, action: action.to_owned(), field: "0", expected, actual });
      }
      checked += 1;
    }
  }
  Ok(checked)
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_matches_conflicting_append() {
  let checked = run_mbt(
    SPEC,
    conflicting_append_walk("init"),
    "config_resolution_mbt_test::config_resolution_matches_conflicting_append",
    replay_conflicting_append,
  )
  .expect("the completed append must not read the other object's list");
  assert_eq!(checked, 1, "the trace must resolve the conflicting append once");
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_rejects_append_reads_sibling() {
  let mismatch = run_mbt(
    SPEC,
    conflicting_append_walk("initAppendReadsSibling"),
    "config_resolution_mbt_test::config_resolution_rejects_append_reads_sibling",
    replay_conflicting_append,
  )
  .expect_err("the sibling's 2 must not precede the completed append's 1");
  assert_eq!((mismatch.step_index, mismatch.action.as_str(), mismatch.field), (2, "runConflictingAppend", "0"));
  assert_eq!((mismatch.expected.as_str(), mismatch.actual.as_str()), ("2,1", "1"));
}

/// An append comes to `a.x` on the `route` that the spec describes. The second value is the path of the object that the
/// append is written in.
fn build_copies_hocon(route: &str, start: &str, mark: &str, is_deep: bool) -> (String, &'static str) {
  let append = |field: &str, element: i32| {
    if is_deep {
      format!("{{{field} = {{y = {{k += {element}}}}}}}")
    } else {
      format!("{{{field} = {{k += {element}}}}}")
    }
  };
  let written = append("x", 1);
  let (fields, owner) = match route {
    | "chain" => (format!("a = ${{c}}\na = {{m = 1}}\nc = {written} ${{?a}}"), "c.x"),
    | "hops" => (format!("a = ${{b}}\na = {{m = 1}}\nb = ${{c}}\nc = {written} ${{?a}}"), "c.x"),
    | "loop" => (format!("a = {{x = {{}}}}\na = ${{c}}\nc = {written}\nc = ${{a}}"), "c.x"),
    | "inner" => (format!("a = {}\na = ${{a}}\na = {{x = ${{a.v}}}}", append("v", 1)), "a.v"),
    | "above" => (format!("a = ${{c}}\nc = {written}\na = ${{a}}\na = {}", append("x", 2)), "c.x"),
    | other => panic!("unexpected route `{other}`"),
  };
  let reader = if start.is_empty() { String::new() } else { format!("{start} = ${{{mark}a.x}}\n") };
  (reader + &fields, owner)
}

/// Compares the copy in `a.x`, the field that the append is written in, and then the reader. Returns every route and
/// reader with whether the append stands one object deeper.
fn replay_copies_traces(traces: &[ConfigValue]) -> Result<BTreeSet<(String, String, bool)>, Mismatch> {
  let mut seen = BTreeSet::new();
  for (trace_index, trace) in traces.iter().enumerate() {
    for (step_index, state) in extract_states(trace).iter().enumerate() {
      let action = field_str(state, "mbt::actionTaken");
      if action != "runAnyCopies" {
        continue;
      }
      let reference = field_str_map(state, "reference");
      let (route, start) = (&reference["name"], &reference["start"]);
      let mark = if reference["kind"] == "opt" { "?" } else { "" };
      let is_deep = field_str_map(state, "fbKind")["b"] == "lit";
      let (document, owner) = build_copies_hocon(route, start, mark, is_deep);
      let resolved = Config::parse_str(&document).expect("valid document").resolve();
      let entry = if is_deep { "y.k" } else { "k" };
      let read = |path: &str| match &resolved {
        | Ok(config) => config.get_int_list(&format!("{path}.{entry}")).map_or_else(
          |error| format!("{error:?}"),
          |items| items.iter().map(i32::to_string).collect::<Vec<_>>().join(","),
        ),
        | Err(ConfigError::Cycle { .. }) => "cycle".to_owned(),
        | Err(error) => format!("{error:?}"),
      };
      let expect = |field: &str| match reference["outcome"].as_str() {
        | "value" => elements(field_list(state, field)),
        | outcome => outcome.to_owned(),
      };
      let mut fields = vec![("xs", expect("xs"), "a.x"), ("ys", expect("ys"), owner)];
      if !start.is_empty() {
        fields.push(("start", expect("xs"), start));
      }
      for (field, expected, path) in fields {
        let actual = read(path);
        if actual != expected {
          return Err(Mismatch { trace_index, step_index, action: action.to_owned(), field, expected, actual });
        }
      }
      seen.insert((route.clone(), start.clone(), is_deep));
    }
  }
  Ok(seen)
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_matches_copied_appends() {
  let seen = run_mbt(
    SPEC,
    copy_walks("init"),
    "config_resolution_mbt_test::config_resolution_matches_copied_appends",
    replay_copies_traces,
  )
  .expect("a copied append must be evaluated in the field that it is written in");
  let mut walks = BTreeSet::new();
  for is_deep in [false, true] {
    for route in ["chain", "hops", "loop", "inner"] {
      walks.extend(["", "0", "zz"].map(|start| (route.to_owned(), start.to_owned(), is_deep)));
    }
    walks.insert(("above".to_owned(), String::new(), is_deep));
  }
  assert_eq!(seen, walks);
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_rejects_copy_reads_final() {
  let mismatch = run_mbt(
    SPEC,
    copy_walks("initCopyReadsFinal"),
    "config_resolution_mbt_test::config_resolution_rejects_copy_reads_final",
    replay_copies_traces,
  )
  .expect_err("a copied append that reads the final value of its field must diverge");
  assert_eq!((mismatch.action.as_str(), mismatch.field), ("runAnyCopies", "xs"));
  assert_eq!((mismatch.expected.as_str(), mismatch.actual.as_str()), ("1,1", "1"), "the element is there twice");
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_rejects_layers_read_twice() {
  let mismatch = run_mbt(
    SPEC,
    copy_walks("initLayersReadTwice"),
    "config_resolution_mbt_test::config_resolution_rejects_layers_read_twice",
    replay_copies_traces,
  )
  .expect_err("a lookup that reads the layers of a field twice must diverge");
  assert_eq!((mismatch.action.as_str(), mismatch.field), ("runAnyCopies", "xs"));
  assert_eq!(mismatch.expected, "cycle");
  assert!(["1", "2"].contains(&mismatch.actual.as_str()), "a value has to be there: {mismatch:?}");
}

/// The variables that are set, each with its own name as its value.
struct SetVariables(Vec<String>);

impl SetVariables {
  /// The variables of a `runEnvironment` step, for a reference to `path`.
  fn of(variables: &str, path: &str) -> Self {
    let suffixes: &[&str] = match variables {
      | "none" => &[],
      | "name" => &[""],
      | "nested" => &["", ".below"],
      | "list" => &["_0", "_1"],
      | "gap" => &["_0", "_2"],
      | "noFirst" => &["_1"],
      | other => panic!("unexpected variables `{other}`"),
    };
    Self(suffixes.iter().map(|suffix| format!("{path}{suffix}")).collect())
  }
}

impl EnvProvider for SetVariables {
  fn get(&self, name: &str) -> Result<Option<String>, EnvError> {
    Ok(self.0.iter().find(|set| *set == name).cloned())
  }

  fn names_with_prefix(&self, prefix: &str) -> Result<Vec<String>, EnvError> {
    Ok(self.0.iter().filter(|set| set.starts_with(prefix)).cloned().collect())
  }
}

/// What the field `r` of a document read, in the words of the spec.
fn read_reference(hocon: &str, env: &SetVariables, path: &str) -> String {
  let config = Config::parse_str(hocon).unwrap_or_else(|e| panic!("parse `{hocon}` failed: {e}"));
  let resolved = match config.resolve_with_env(ResolveOptions::default(), env) {
    | Ok(resolved) => resolved,
    | Err(ConfigError::Cycle { .. }) => return "cycle".to_owned(),
    | Err(ConfigError::UnresolvedSubstitution { .. }) => return "unresolved".to_owned(),
    | Err(ConfigError::WrongType { .. }) => return "wrongType".to_owned(),
    | Err(other) => panic!("unexpected error for `{hocon}`: {other:?}"),
  };
  let value = match resolved.root().get("r") {
    // `r = [R]`
    | Some(ConfigValue::List(items, _)) if hocon.contains("r = [") => items.first(),
    | value => value,
  };
  let Some(value) = value else {
    return "missing".to_owned();
  };
  let rendered = value.to_string();
  let known = [
    (r#""tree""#.to_owned(), "value"),
    ("null".to_owned(), "null"),
    ("[1]".to_owned(), "ownAppend"),
    (format!(r#""{path}""#), "variable"),
    (format!(r#"{{"below":"{path}.below"}}"#), "object"),
    (format!(r#"["{path}_0"]"#), "element0"),
    (format!(r#"["{path}_0","{path}_1"]"#), "elements01"),
  ];
  let name = known.iter().find(|(text, _)| *text == rendered).map(|(_, name)| (*name).to_owned());
  name.unwrap_or(rendered)
}

/// The document that the spec names `tree`, with `R` for the reference of the reader `r`, and the path of the reference.
fn environment_document(tree: &str) -> (&'static str, &'static str) {
  match tree {
    | "absent" => ("r = R", "n"),
    | "value" => ("n = tree\nr = R", "n"),
    | "null" => ("n = null\nr = R", "n"),
    | "omitted" => ("n = ${?unset}\nr = R", "n"),
    | "nullParent" => ("n = null\nr = R", "n.k"),
    | "nestedOmitted" => ("p.c = ${?unset}\nr = R", "p.c"),
    | "pending" => ("n.k = ${?unset}\nr = R", "n.k"),
    | "self" => ("p.c = ${?p.c}\nr = R", "p.c"),
    | "ownAppend" => ("p.c = ${?p.c} [1]\np = ${p}\nr = R", "p.c"),
    | "quoted" => ("r = R", "p.c"),
    | "sibling" => ("p.c = ${?unset}\np.d = ${?p.c}\nr = R", "p.c"),
    | "siblingLayer" => ("p.c = ${?unset}\np.d = ${?p.c}\nr = ${?unset}\nr = R", "p.c"),
    | "siblingList" => ("p.c = ${?unset}\np.d = ${?p.c}\nr = ${?unset}\nr = [R]", "p.c"),
    | "siblingThrough" => ("p.c = ${?unset}\np.d = ${?p.c}\nr = ${?m}\nr = ${?unset}\nm = R", "p.c"),
    | "layerSibling" => ("p.c = ${?unset}\np.d = ${?unset}\np.d = ${?p.c}\nr = R", "p.c"),
    | "copied" => ("p = ${q}\nq.c = ${?unset}\nr = R", "p.c"),
    | "replaced" => ("n = 9\nn.k = ${?unset}\nr = R", "n.k"),
    | "requiredSelf" => ("g = 9\ng.c = ${g.c}\nr = R", "g.c"),
    | "early" => ("n.k = ${?unset}\na = ${?n}\nr = R", "n.k"),
    | "pendingLayer" => ("n.k = ${?unset}\nr = ${?unset}\nr = R", "n.k"),
    | other => panic!("unexpected tree `{other}`"),
  }
}

/// Resolves the document of every `runEnvironment` step, and returns every pair of a tree and what was read.
fn replay_environment_traces(traces: &[ConfigValue]) -> Result<BTreeSet<(String, String)>, Mismatch> {
  let mut seen = BTreeSet::new();
  for (trace_index, trace) in traces.iter().enumerate() {
    for (step_index, state) in extract_states(trace).iter().enumerate() {
      let action = field_str(state, "mbt::actionTaken");
      if field_str(state, "phase") != "environment" {
        continue;
      }
      let reference = field_str_map(state, "reference");
      let (document, path) = environment_document(&reference["name"]);
      let (mark, suffix) = match reference["kind"].as_str() {
        | "req" => ("", ""),
        | "opt" => ("?", ""),
        | "reqList" => ("", "[]"),
        | "optList" => ("?", "[]"),
        | other => panic!("unexpected form `{other}`"),
      };
      let env = SetVariables::of(&reference["start"], path);
      let key = if reference["name"] == "quoted" { r#""p.c""# } else { path };
      let hocon = document.replace('R', &format!("${{{mark}{key}{suffix}}}"));
      let actual = read_reference(&hocon, &env, path);
      if actual != reference["outcome"] {
        return Err(Mismatch {
          trace_index,
          step_index,
          action: action.to_owned(),
          field: "reference",
          expected: reference["outcome"].clone(),
          actual,
        });
      }
      seen.insert((reference["name"].clone(), actual));
    }
  }
  Ok(seen)
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_matches_environment_lookups() {
  let seen = run_mbt(
    SPEC,
    environment_walks("init"),
    "config_resolution_mbt_test::config_resolution_matches_environment_lookups",
    replay_environment_traces,
  )
  .expect("a reference without a value in the tree must read the environment, and no other one");
  for (tree, outcomes) in [
    ("absent", &["element0", "elements01", "missing", "object", "unresolved", "variable"][..]),
    ("value", &["value"]),
    ("null", &["null"]),
    ("omitted", &["missing", "unresolved"]),
    ("nullParent", &["missing", "object", "unresolved", "variable"]),
    ("nestedOmitted", &["missing", "object", "unresolved", "variable"]),
    ("pending", &["missing", "unresolved"]),
    ("self", &["missing", "unresolved"]),
    ("quoted", &["missing", "unresolved"]),
    ("ownAppend", &["ownAppend"]),
  ] {
    let of_tree: Vec<_> = seen.iter().filter(|(name, _)| name == tree).map(|(_, outcome)| outcome.as_str()).collect();
    assert_eq!(of_tree, outcomes, "{tree}");
  }
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_rejects_env_shadows_tree() {
  let mismatch = run_mbt(
    SPEC,
    environment_walks("initEnvShadowsTree"),
    "config_resolution_mbt_test::config_resolution_rejects_env_shadows_tree",
    replay_environment_traces,
  )
  .expect_err("a variable that wins over the tree must diverge");
  assert_eq!((mismatch.action.as_str(), mismatch.field), ("stepEnvironment", "reference"));
  assert!(
    matches!(mismatch.expected.as_str(), "variable" | "object" | "element0" | "elements01"),
    "the mutant read no variable: {mismatch:?}"
  );
  assert!(
    matches!(mismatch.actual.as_str(), "value" | "null" | "missing" | "unresolved" | "ownAppend"),
    "the kernel read the environment: {mismatch:?}"
  );
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_rejects_omission_hides_env() {
  let mismatch = run_mbt(
    SPEC,
    environment_walks("initOmissionHidesEnv"),
    "config_resolution_mbt_test::config_resolution_rejects_omission_hides_env",
    replay_environment_traces,
  )
  .expect_err("the mutant kept an omitted child in a resolved object");
  assert_eq!((mismatch.action.as_str(), mismatch.field), ("stepEnvironment", "reference"));
  assert!(matches!(mismatch.expected.as_str(), "missing" | "unresolved"), "wrong omission {mismatch:?}");
  assert!(matches!(mismatch.actual.as_str(), "variable" | "object"), "missing fallback {mismatch:?}");
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_matches_nested_omissions() {
  let seen = run_mbt(
    SPEC,
    omission_walks("init"),
    "config_resolution_mbt_test::config_resolution_matches_nested_omissions",
    replay_environment_traces,
  )
  .expect("a nested field without a value must hide its variable as the first reader of the path found it");
  let hidden = ["missing", "unresolved"];
  let visible = ["missing", "object", "unresolved", "variable"];
  for (tree, outcomes) in [
    ("sibling", &hidden[..]),
    ("siblingLayer", &visible),
    ("siblingList", &hidden),
    ("siblingThrough", &visible),
    ("layerSibling", &visible),
    ("copied", &visible),
    ("replaced", &visible),
    ("requiredSelf", &["cycle"]),
    ("early", &visible),
    ("pendingLayer", &hidden),
  ] {
    let of_tree: Vec<_> = seen.iter().filter(|(name, _)| name == tree).map(|(_, outcome)| outcome.as_str()).collect();
    assert_eq!(of_tree, outcomes, "{tree}");
  }
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_rejects_env_masks_cycle() {
  run_mbt(
    SPEC,
    omission_walks("initEnvMasksCycle"),
    "config_resolution_mbt_test::config_resolution_rejects_env_masks_cycle",
    |traces| {
      let mismatch = replay_environment_traces(traces).expect_err("the variable masked a required cycle");
      let state = &extract_states(&traces[mismatch.trace_index])[mismatch.step_index];
      let reference = field_str_map(state, "reference");
      assert_eq!((mismatch.action.as_str(), mismatch.field), ("stepOmissions", "reference"), "{mismatch:?}");
      assert_eq!(reference["name"], "requiredSelf", "{mismatch:?}");
      assert_eq!(reference["start"], "name", "{mismatch:?}");
      assert_eq!(mismatch.expected, "variable", "{mismatch:?}");
      assert_eq!(mismatch.actual, "cycle", "{mismatch:?}");
    },
  );
}

/// Asserts that a walk of the mutant diverges at a document of `trees`, where the mutant hides a variable that the kernel
/// reads, or reads one that the kernel hides.
fn assert_omission_diverges(init: &'static str, test: &'static str, trees: &[&str], mutant_hides: bool) {
  let (tree, mismatch) = run_mbt(SPEC, omission_walks(init), test, |traces| {
    let mismatch = replay_environment_traces(traces)
      .expect_err("the mutant decided differently whether a nested field hides its variable");
    let state = &extract_states(&traces[mismatch.trace_index])[mismatch.step_index];
    (field_str_map(state, "reference")["name"].clone(), mismatch)
  });
  assert!(trees.contains(&tree.as_str()), "the mutant changes no `{tree}`: {mismatch:?}");
  assert_eq!((mismatch.action.as_str(), mismatch.field), ("stepOmissions", "reference"), "{mismatch:?}");
  let (hidden, visible) =
    if mutant_hides { (&mismatch.expected, &mismatch.actual) } else { (&mismatch.actual, &mismatch.expected) };
  assert!(matches!(hidden.as_str(), "missing" | "unresolved"), "no omission: {mismatch:?}");
  assert!(matches!(visible.as_str(), "variable" | "object"), "no variable: {mismatch:?}");
}

/// The rule of the kernel before #3527.
#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_rejects_omission_sticks() {
  assert_omission_diverges(
    "initOmissionSticks",
    "config_resolution_mbt_test::config_resolution_rejects_omission_sticks",
    &["siblingLayer", "siblingThrough", "layerSibling", "copied", "replaced"],
    true,
  );
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_rejects_first_reader_forgotten() {
  assert_omission_diverges(
    "initFirstReaderForgotten",
    "config_resolution_mbt_test::config_resolution_rejects_first_reader_forgotten",
    &["sibling", "siblingList"],
    false,
  );
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_rejects_replaced_object_hides() {
  assert_omission_diverges(
    "initReplacedObjectHides",
    "config_resolution_mbt_test::config_resolution_rejects_replaced_object_hides",
    &["replaced"],
    true,
  );
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_rejects_layer_list_apart() {
  assert_omission_diverges(
    "initLayerListApart",
    "config_resolution_mbt_test::config_resolution_rejects_layer_list_apart",
    &["siblingList"],
    false,
  );
}

/// The document that the spec names `name`, and the field that a reader reads in it.
fn build_whole_value_hocon(name: &str, start: &str, mark: &str, has_literal: bool) -> String {
  let (fields, read) = match name {
    | "identity" => {
      let below = if has_literal { "a = {x = [1]}\n" } else { "" };
      (format!("{below}a = ${{b}}\nb = {{x = ${{?a.x}} [2]}}\nb = ${{{mark}b}}"), "a.x")
    },
    | "outer" => {
      let below = if has_literal { "[1]" } else { "{x = 1}" };
      let layers = "b = ${c}\nc = ${a}\nc.x += 2\na = ${b.x}";
      (format!("b.x = {below}\na.x = ${{{mark}b.x}}\n{layers}"), "a")
    },
    | "partial" => {
      let lowest = if has_literal { "{x = {x = ${late}}}" } else { "{x = ${late}}" };
      (format!("c.x = {lowest}\nc.x = ${{late}}\nc.x = ${{c}}"), "c.x")
    },
    | other => panic!("unexpected document `{other}`"),
  };
  let reader = if start.is_empty() { String::new() } else { format!("{start} = ${{{mark}{read}}}\n") };
  reader + &fields
}

/// Resolves `document`. The value of `late` comes with the second resolve of a "partial" one.
fn resolve_whole_value(name: &str, document: &str) -> Result<Config, ConfigError> {
  let parsed = Config::parse_str(document).expect("valid document");
  if name != "partial" {
    return parsed.resolve();
  }
  let partial = parsed.resolve_with(ResolveOptions::default().with_allow_unresolved(true))?;
  partial.with_fallback(&Config::parse_str("late = {z = 3}").expect("valid document")).resolve()
}

/// The elements at `path`. In a "partial" document, the `z` of the object there and of every `x` inside it.
fn whole_value_at(config: &Config, name: &str, path: &str) -> String {
  if name != "partial" {
    return config.get_int_list(path).map_or_else(
      |error| format!("{error:?}"),
      |items| items.iter().map(i32::to_string).collect::<Vec<_>>().join(","),
    );
  }
  let objects = successors(Some(path.to_owned()), |path| Some(format!("{path}.x")));
  let present = objects.take_while(|path| config.has_path(path).expect("valid path"));
  let read = |path: String| config.get_int(&format!("{path}.z")).map_or_else(|e| format!("{e:?}"), |z| z.to_string());
  present.map(read).collect::<Vec<_>>().join(",")
}

/// Compares the two fields that the spec names for the document, and then the reader. Returns every document and reader
/// with whether a literal stands below it.
fn replay_whole_value_traces(traces: &[ConfigValue]) -> Result<BTreeSet<(String, String, bool)>, Mismatch> {
  let mut seen = BTreeSet::new();
  for (trace_index, trace) in traces.iter().enumerate() {
    for (step_index, state) in extract_states(trace).iter().enumerate() {
      let action = field_str(state, "mbt::actionTaken");
      if action != "runAnyWholeValue" {
        continue;
      }
      let reference = field_str_map(state, "reference");
      let (name, start) = (&reference["name"], &reference["start"]);
      let mark = if reference["kind"] == "opt" { "?" } else { "" };
      let has_literal = field_str_map(state, "fbKind")["b"] == "lit";
      let resolved = resolve_whole_value(name, &build_whole_value_hocon(name, start, mark, has_literal));
      let mut fields = match name.as_str() {
        | "identity" => vec![("xs", "xs", "a.x"), ("ys", "ys", "b.x")],
        | "outer" => vec![("xs", "xs", "a"), ("ys", "ys", "c.x")],
        | _ => vec![("xs", "xs", "c.x")],
      };
      if !start.is_empty() {
        fields.push(("start", "xs", start));
      }
      for (field, values, path) in fields {
        let expected = match reference["outcome"].as_str() {
          | "value" => elements(field_list(state, values)),
          | outcome => outcome.to_owned(),
        };
        let actual = match &resolved {
          | Ok(config) => whole_value_at(config, name, path),
          | Err(ConfigError::Cycle { .. }) => "cycle".to_owned(),
          | Err(ConfigError::WrongType { .. }) => "wrongType".to_owned(),
          | Err(error) => format!("{error:?}"),
        };
        if actual != expected {
          return Err(Mismatch {
            trace_index,
            step_index,
            action: format!("{action} {name}"),
            field,
            expected,
            actual,
          });
        }
      }
      seen.insert((name.clone(), start.clone(), has_literal));
    }
  }
  Ok(seen)
}

fn matches_whole_values(traces: &[ConfigValue]) {
  let seen =
    replay_whole_value_traces(traces).expect("a value that a lookup has read to its end must be handed on whole");
  let mut documents = BTreeSet::new();
  for name in ["identity", "outer", "partial"] {
    for has_literal in [false, true] {
      let starts: &[&str] = if name == "identity" && has_literal { &[""] } else { &["", "0", "zz"] };
      documents.extend(starts.iter().map(|start| (name.to_owned(), (*start).to_owned(), has_literal)));
    }
  }
  assert_eq!(seen, documents);
}

/// The first divergence of the walks of a mutant is in the document `name`, where the spec and the kernel have one of
/// the pairs in `values`.
fn rejects_whole_values(traces: &[ConfigValue], name: &str, values: [(&str, &str); 2]) {
  let mismatch = replay_whole_value_traces(traces).expect_err("the mutant must diverge");
  assert_eq!((mismatch.action, mismatch.field), (format!("runAnyWholeValue {name}"), "xs"));
  let found = (mismatch.expected.as_str(), mismatch.actual.as_str());
  assert!(values.contains(&found), "{name}: {found:?} is none of {values:?}");
}

/// The element of the append is there twice.
fn rejects_identity_appends_twice(traces: &[ConfigValue]) {
  rejects_whole_values(traces, "identity", [("2,2", "2"), ("1,2,2", "1,2")]);
}

/// The lower layer of `b.x` leaks into the value that `b` has from `c`.
fn rejects_outer_stack_leaks(traces: &[ConfigValue]) {
  rejects_whole_values(traces, "outer", [("wrongType", "2"), ("1,2", "2")]);
}

/// An entry with the path of its field closes a cycle.
fn rejects_copy_closes_cycle(traces: &[ConfigValue]) {
  rejects_whole_values(traces, "partial", [("cycle", "3,3,3"), ("cycle", "3,3,3,3")]);
}

#[test]
fn config_resolution_matches_the_cached_walks_of_whole_values() {
  matches_whole_values(&cached_traces(SPEC, whole_value_walks("init")));
}

#[test]
fn config_resolution_rejects_the_cached_mutants_of_whole_values() {
  rejects_identity_appends_twice(&cached_traces(SPEC, whole_value_walks("initIdentityAppendsTwice")));
  rejects_outer_stack_leaks(&cached_traces(SPEC, whole_value_walks("initOuterStackLeaks")));
  rejects_copy_closes_cycle(&cached_traces(SPEC, whole_value_walks("initCopyClosesCycle")));
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_matches_whole_values() {
  let test = "config_resolution_mbt_test::config_resolution_matches_whole_values";
  run_mbt(SPEC, whole_value_walks("init"), test, matches_whole_values);
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_rejects_identity_appends_twice() {
  let test = "config_resolution_mbt_test::config_resolution_rejects_identity_appends_twice";
  run_mbt(SPEC, whole_value_walks("initIdentityAppendsTwice"), test, rejects_identity_appends_twice);
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_rejects_outer_stack_leaks() {
  let test = "config_resolution_mbt_test::config_resolution_rejects_outer_stack_leaks";
  run_mbt(SPEC, whole_value_walks("initOuterStackLeaks"), test, rejects_outer_stack_leaks);
}

#[test]
#[ignore = "runs quint for model-based testing; executed by the quint CI job"]
fn config_resolution_rejects_copy_closes_cycle() {
  let test = "config_resolution_mbt_test::config_resolution_rejects_copy_closes_cycle";
  run_mbt(SPEC, whole_value_walks("initCopyClosesCycle"), test, rejects_copy_closes_cycle);
}
