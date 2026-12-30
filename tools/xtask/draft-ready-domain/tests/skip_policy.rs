// SPDX-License-Identifier: Apache-2.0
use draft_ready_domain::skip_policy::{
  allow_ci_success_tag_skip, allow_route_skip, allow_veil_spec_skip, CiSuccessTagKind, RouteJobKind,
  WorkflowOriginCounts,
};

fn counts(lean_verify: u32, pr_readiness_tests: u32, other: u32) -> WorkflowOriginCounts {
  WorkflowOriginCounts { lean_verify, pr_readiness_tests, other }
}

#[test]
fn veil_spec_skip_allows_only_non_empty_lean_verify_runs() {
  assert!(allow_veil_spec_skip(counts(1, 0, 0)));
  assert!(allow_veil_spec_skip(counts(2, 0, 0)));
  assert!(!allow_veil_spec_skip(counts(0, 0, 0)));
  assert!(!allow_veil_spec_skip(counts(0, 1, 0)));
  assert!(!allow_veil_spec_skip(counts(0, 0, 1)));
  assert!(!allow_veil_spec_skip(counts(1, 1, 0)));
  assert!(!allow_veil_spec_skip(counts(1, 0, 1)));
  assert!(!allow_veil_spec_skip(counts(1, 1, 1)));
}

#[test]
fn unexpanded_ci_success_tag_allows_single_or_paired_trusted_origins_on_draft_and_ready() {
  for ready in [false, true] {
    assert!(allow_ci_success_tag_skip(CiSuccessTagKind::Unexpanded, ready, counts(1, 0, 0)));
    assert!(allow_ci_success_tag_skip(CiSuccessTagKind::Unexpanded, ready, counts(0, 1, 0)));
    assert!(allow_ci_success_tag_skip(CiSuccessTagKind::Unexpanded, ready, counts(1, 1, 0)));

    assert!(!allow_ci_success_tag_skip(CiSuccessTagKind::Unexpanded, ready, counts(0, 0, 0)));
    assert!(!allow_ci_success_tag_skip(CiSuccessTagKind::Unexpanded, ready, counts(2, 0, 0)));
    assert!(!allow_ci_success_tag_skip(CiSuccessTagKind::Unexpanded, ready, counts(0, 2, 0)));
    assert!(!allow_ci_success_tag_skip(CiSuccessTagKind::Unexpanded, ready, counts(2, 1, 0)));
    assert!(!allow_ci_success_tag_skip(CiSuccessTagKind::Unexpanded, ready, counts(1, 2, 0)));
    assert!(!allow_ci_success_tag_skip(CiSuccessTagKind::Unexpanded, ready, counts(0, 0, 1)));
    assert!(!allow_ci_success_tag_skip(CiSuccessTagKind::Unexpanded, ready, counts(1, 0, 1)));
    assert!(!allow_ci_success_tag_skip(CiSuccessTagKind::Unexpanded, ready, counts(0, 1, 1)));
    assert!(!allow_ci_success_tag_skip(CiSuccessTagKind::Unexpanded, ready, counts(1, 1, 1)));
  }
}

#[test]
fn expanded_ci_success_tag_preserves_homogeneous_draft_only_provenance_and_rejects_mixed() {
  // Draft PRs accept homogeneous Lean Verify or homogeneous PR readiness tests runs.
  assert!(allow_ci_success_tag_skip(CiSuccessTagKind::Expanded, false, counts(1, 0, 0)));
  assert!(allow_ci_success_tag_skip(CiSuccessTagKind::Expanded, false, counts(2, 0, 0)));
  assert!(allow_ci_success_tag_skip(CiSuccessTagKind::Expanded, false, counts(0, 1, 0)));
  assert!(allow_ci_success_tag_skip(CiSuccessTagKind::Expanded, false, counts(0, 2, 0)));

  // Mixed provenance (Lean Verify + PR readiness tests) is strictly rejected for expanded tags.
  assert!(!allow_ci_success_tag_skip(CiSuccessTagKind::Expanded, false, counts(1, 1, 0)));
  assert!(!allow_ci_success_tag_skip(CiSuccessTagKind::Expanded, false, counts(2, 1, 0)));
  assert!(!allow_ci_success_tag_skip(CiSuccessTagKind::Expanded, false, counts(1, 2, 0)));

  // Empty or untrusted origins are rejected.
  assert!(!allow_ci_success_tag_skip(CiSuccessTagKind::Expanded, false, counts(0, 0, 0)));
  assert!(!allow_ci_success_tag_skip(CiSuccessTagKind::Expanded, false, counts(0, 0, 1)));
  assert!(!allow_ci_success_tag_skip(CiSuccessTagKind::Expanded, false, counts(1, 0, 1)));
  assert!(!allow_ci_success_tag_skip(CiSuccessTagKind::Expanded, false, counts(0, 1, 1)));

  // Ready PRs never allow skipped expanded tags, regardless of workflow provenance.
  for c in [counts(1, 0, 0), counts(0, 1, 0), counts(1, 1, 0), counts(0, 0, 0), counts(0, 0, 1)] {
    assert!(!allow_ci_success_tag_skip(CiSuccessTagKind::Expanded, true, c), "ready expanded must reject {c:?}");
  }
}

#[test]
fn route_skip_needs_the_other_route_to_have_passed() {
  for (docs_passed, code_passed) in [(false, false), (false, true), (true, false), (true, true)] {
    for kind in [RouteJobKind::CodeJob, RouteJobKind::FastGatesAislop] {
      assert_eq!(
        allow_route_skip(kind, docs_passed, code_passed),
        docs_passed,
        "{kind:?} docs={docs_passed} code={code_passed}"
      );
    }
    assert_eq!(
      allow_route_skip(RouteJobKind::DocsCheck, docs_passed, code_passed),
      code_passed,
      "docs={docs_passed} code={code_passed}"
    );
  }
}
