// SPDX-License-Identifier: Apache-2.0
use super::{
  evaluate, normalize_rel_path, ObservedRecord, RegistrationExpectation, RegistrationKey, ScopeKind, VerdictCode,
};

fn reg(id: &str, test: &str, spec: &str) -> RegistrationExpectation {
  RegistrationExpectation {
    id: id.to_string(),
    key: RegistrationKey {
      scope: ScopeKind::Manifest("tools/xtask/Cargo.toml".to_string()),
      target: "sample_mbt".to_string(),
      test: test.to_string(),
    },
    expected_spec: spec.to_string(),
  }
}

fn obs(test: &str, spec: &str, steps_replayed: u64) -> ObservedRecord {
  ObservedRecord {
    key: RegistrationKey {
      scope: ScopeKind::Manifest("tools/xtask/Cargo.toml".to_string()),
      target: "sample_mbt".to_string(),
      test: test.to_string(),
    },
    spec: spec.to_string(),
    steps_replayed,
    mode: Some("fixture".to_string()),
    role: Some("positive".to_string()),
  }
}

#[test]
fn normalize_rel_path_collapses_slashes_and_dot_prefixes() {
  assert_eq!(normalize_rel_path("././crates\\fraktor-actor//specs/a.qnt"), "crates/fraktor-actor/specs/a.qnt");
  assert_eq!(normalize_rel_path("  tools/xtask/specs/mbt_evidence.qnt "), "tools/xtask/specs/mbt_evidence.qnt");
}

#[test]
fn evaluate_checks_multiple_registrations_and_reports_each_divergence() {
  let regs = vec![
    reg("a-ok", "test_a", "specs/a.qnt"),
    reg("b-zero", "test_b", "specs/b.qnt"),
    reg("c-missing", "test_c", "specs/c.qnt"),
  ];
  let records = vec![obs("test_a", "specs/a.qnt", 3), obs("test_b", "specs/b.qnt", 0)];
  let divs = evaluate(&regs, &records, &[]);
  assert_eq!(divs.len(), 2);
  assert_eq!(divs[0].code, VerdictCode::ZeroSteps);
  assert_eq!(divs[0].registration_id, "b-zero");
  assert_eq!(divs[1].code, VerdictCode::MissingRecord);
  assert_eq!(divs[1].registration_id, "c-missing");
}

#[test]
fn evaluate_fails_closed_when_any_matching_record_has_zero_steps() {
  let regs = vec![reg("a", "test_a", "specs/a.qnt")];
  let records = vec![obs("test_a", "specs/a.qnt", 5), obs("test_a", "specs/a.qnt", 0)];
  let divs = evaluate(&regs, &records, &[]);
  assert_eq!(divs.len(), 1);
  assert_eq!(divs[0].code, VerdictCode::ZeroSteps);
}
