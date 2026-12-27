// SPDX-License-Identifier: Apache-2.0
//! Every rule of a proof part breaks alone, and the path has the first fault it shows (#3212).
use check_domain::proof_part::{
  brings_state, exempt, judge, judge_parent, replays_parent, Findings, Import, ParentPath, ParentVerdict, ProofPart,
  Replay, StepLimit,
};

const PATH: ParentPath = ParentPath {
  text:          true,
  empty:         false,
  absolute:      false,
  climbs:        false,
  canonical:     true,
  qnt:           true,
  file:          true,
  in_repository: true,
  own_spec:      false,
};
const PART: ProofPart = ProofPart {
  parent:               PATH,
  max_steps:            StepLimit::Integer(1),
  full_max_steps:       StepLimit::Integer(1),
  imports_parent:       true,
  foreign_states:       0,
  own_states:           0,
  own_runs:             0,
  parent_registrations: 1,
  parent_parts:         0,
  parent_replays:       1,
};
const CLEAN: Findings = Findings {
  parent:                ParentVerdict::Accepted,
  max_steps:             false,
  full_max_steps:        false,
  parent_not_imported:   false,
  foreign_state:         false,
  own_state:             false,
  own_run:               false,
  parent_not_registered: false,
  chained:               false,
  parent_without_replay: false,
};

#[test]
fn a_part_that_keeps_every_rule_is_exempt() {
  for full_max_steps in [StepLimit::Integer(1), StepLimit::Absent] {
    let found = judge(ProofPart { full_max_steps, ..PART });
    assert_eq!(found, CLEAN);
    assert!(exempt(found));
  }
}

#[test]
fn each_broken_rule_is_found_alone_and_ends_the_exemption() {
  let other = [StepLimit::Integer(0), StepLimit::Integer(2), StepLimit::Integer(-1), StepLimit::NotInteger];
  let mut cases = vec![
    (ProofPart { max_steps: StepLimit::Absent, ..PART }, Findings { max_steps: true, ..CLEAN }),
    (ProofPart { imports_parent: false, ..PART }, Findings { parent_not_imported: true, ..CLEAN }),
    (ProofPart { foreign_states: 1, ..PART }, Findings { foreign_state: true, ..CLEAN }),
    (ProofPart { own_states: 1, ..PART }, Findings { own_state: true, ..CLEAN }),
    (ProofPart { own_runs: 1, ..PART }, Findings { own_run: true, ..CLEAN }),
    (ProofPart { parent_registrations: 0, ..PART }, Findings { parent_not_registered: true, ..CLEAN }),
    (ProofPart { parent_parts: 1, ..PART }, Findings { chained: true, ..CLEAN }),
    (ProofPart { parent_replays: 0, ..PART }, Findings { parent_without_replay: true, ..CLEAN }),
  ];
  for limit in other {
    cases.push((ProofPart { max_steps: limit, ..PART }, Findings { max_steps: true, ..CLEAN }));
    cases.push((ProofPart { full_max_steps: limit, ..PART }, Findings { full_max_steps: true, ..CLEAN }));
  }
  for (part, expected) in cases {
    assert_eq!(judge(part), expected, "{part:?}");
    assert!(!exempt(expected), "{expected:?}");
  }
}

#[test]
fn the_first_fault_of_the_path_is_named_and_hides_the_rules_about_the_parent() {
  let cases = [
    (ParentPath { text: false, ..PATH }, ParentVerdict::NotText),
    (ParentPath { empty: true, canonical: false, ..PATH }, ParentVerdict::NotText),
    (ParentPath { absolute: true, ..PATH }, ParentVerdict::NotNormalized),
    (ParentPath { climbs: true, file: false, ..PATH }, ParentVerdict::NotNormalized),
    (ParentPath { canonical: false, ..PATH }, ParentVerdict::NotNormalized),
    (ParentPath { qnt: false, ..PATH }, ParentVerdict::NotNormalized),
    (ParentPath { file: false, ..PATH }, ParentVerdict::Missing),
    (ParentPath { in_repository: false, own_spec: true, ..PATH }, ParentVerdict::Missing),
    (ParentPath { own_spec: true, ..PATH }, ParentVerdict::SelfReference),
  ];
  for (parent, verdict) in cases {
    assert_eq!(judge_parent(parent), verdict, "{parent:?}");
    let found = judge(ProofPart { parent, imports_parent: false, parent_registrations: 0, parent_replays: 0, ..PART });
    assert_eq!(found, Findings { parent: verdict, ..CLEAN }, "{parent:?}");
    assert!(!exempt(found));
  }
}

#[test]
fn only_a_valid_positive_quint_connect_replay_of_the_parent_counts() {
  let replay = Replay { of_parent: true, positive: true, quint_connect: true, valid: true };
  assert!(replays_parent(replay));
  for broken in [
    Replay { of_parent: false, ..replay },
    Replay { positive: false, ..replay },
    Replay { quint_connect: false, ..replay },
    Replay { valid: false, ..replay },
  ] {
    assert!(!replays_parent(broken), "{broken:?}");
  }
}

#[test]
fn only_state_from_outside_the_part_and_its_parent_is_foreign() {
  let import = Import { own_spec: false, of_parent: false, has_state: true };
  assert!(brings_state(import));
  for other in
    [Import { own_spec: true, ..import }, Import { of_parent: true, ..import }, Import { has_state: false, ..import }]
  {
    assert!(!brings_state(other), "{other:?}");
  }
}
