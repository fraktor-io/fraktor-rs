// SPDX-License-Identifier: Apache-2.0
//! Replays `tools/module-file-domain/specs/module_file.qnt` directly against
//! `module-file-domain` (#1808). Each step checks either `reads_own_dir` or
//! `test_only`, rejecting unknown `kind` or `loaded` values. Broken models
//! serve as negative controls that diverge at pinned steps and fields.
use module_file_domain::{reads_own_dir, test_only};
use serde_json::Value;

#[derive(Clone, Copy, PartialEq)]
enum Model {
  Faithful,
  PathLoadedReadsSubdir,
  PathReadsSubdir,
}

impl Model {
  fn reads_own_dir(self, loaded_by_name: bool, has_path: bool) -> bool {
    match self {
      | Self::Faithful => has_path || !loaded_by_name,
      | Self::PathLoadedReadsSubdir => has_path,
      | Self::PathReadsSubdir => !loaded_by_name,
    }
  }
}

#[derive(Clone, Copy, PartialEq)]
enum VerdictModel {
  Faithful,
  IgnoresFalseGate,
  IgnoresCrateRoot,
  ExemptsUndeclared,
}

impl VerdictModel {
  fn test_only(self, root: bool, gated: &[bool]) -> bool {
    let all = gated.iter().all(|gate| *gate);
    match self {
      | Self::Faithful => !root && !gated.is_empty() && all,
      | Self::IgnoresFalseGate => !root && !gated.is_empty(),
      | Self::IgnoresCrateRoot => !gated.is_empty() && all,
      | Self::ExemptsUndeclared => !root && (gated.is_empty() || all),
    }
  }
}

fn parse_loaded_by_name(loaded: &str, step: usize) -> bool {
  match loaded {
    | "byName" => true,
    | "byPath" => false,
    | other => panic!("unknown loaded value {other:?} at step {step}"),
  }
}

fn replay_with(model: Model, verdict: VerdictModel) -> Vec<(usize, &'static str)> {
  let traces: Vec<Vec<Value>> = serde_json::from_str(include_str!("module_file_domain_traces.json")).unwrap();
  assert_eq!(traces.iter().map(Vec::len).collect::<Vec<_>>(), vec![5, 6]);
  let mut differences = Vec::new();
  for (step, state) in traces.iter().flatten().enumerate() {
    match state["kind"].as_str().unwrap_or_else(|| panic!("missing kind at step {step}")) {
      | "verdict" => {
        let root = state["crateRoot"].as_bool().unwrap();
        let gated: Vec<bool> = state["gated"].as_array().unwrap().iter().map(|gate| gate.as_bool().unwrap()).collect();
        let expected = state["testOnly"].as_bool().unwrap();
        assert_eq!(VerdictModel::Faithful.test_only(root, &gated), expected, "step {step}");
        if test_only(root, &gated) != verdict.test_only(root, &gated) {
          differences.push((step, "testOnly"));
        }
      },
      | "read" => {
        let loaded = state["loaded"].as_str().unwrap_or_else(|| panic!("missing loaded at step {step}"));
        let loaded_by_name = parse_loaded_by_name(loaded, step);
        let has_path = state["hasPath"].as_bool().unwrap();
        let expected = state["readsOwnDir"].as_bool().unwrap();
        assert_eq!(Model::Faithful.reads_own_dir(loaded_by_name, has_path), expected, "step {step}");
        if reads_own_dir(loaded_by_name, has_path) != model.reads_own_dir(loaded_by_name, has_path) {
          differences.push((step, "readsOwnDir"));
        }
      },
      | other => panic!("unknown kind value {other:?} at step {step}"),
    }
  }
  differences
}

fn replay(model: Model) -> Vec<(usize, &'static str)> {
  replay_with(model, VerdictModel::Faithful)
}

#[test]
fn replay_module_file_domain() {
  assert_eq!(replay(Model::Faithful), vec![]);
}

#[test]
fn catches_verdict_ignoring_an_ungated_declaration() {
  assert_eq!(replay_with(Model::Faithful, VerdictModel::IgnoresFalseGate), vec![(7, "testOnly"), (10, "testOnly")]);
}

#[test]
fn catches_verdict_ignoring_the_crate_root() {
  assert_eq!(replay_with(Model::Faithful, VerdictModel::IgnoresCrateRoot), vec![(8, "testOnly")]);
}

#[test]
fn catches_verdict_exempting_an_undeclared_file() {
  assert_eq!(replay_with(Model::Faithful, VerdictModel::ExemptsUndeclared), vec![(9, "testOnly")]);
}

#[test]
fn catches_path_loaded_file_read_as_named() {
  assert_eq!(replay(Model::PathLoadedReadsSubdir), vec![(2, "readsOwnDir")]);
}

#[test]
fn catches_path_read_from_the_named_directory() {
  assert_eq!(replay(Model::PathReadsSubdir), vec![(1, "readsOwnDir")]);
}

#[test]
#[should_panic(expected = "unknown loaded value")]
fn rejects_unknown_loaded_value() {
  let _ = parse_loaded_by_name("bogus", 0);
}
