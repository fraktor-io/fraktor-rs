// SPDX-License-Identifier: Apache-2.0
use xtask_domain::crate_layout::{
  expected_crate_dir, guard_verdict, member_verdict, ref_verdict, tracked_path_verdict, GuardVerdict, MemberVerdict,
  RefVerdict, TrackedPathVerdict,
};

#[test]
fn expected_crate_dir_matches_issue_2183_rules() {
  for (pkg, expected) in [
    ("fraktor-actor", Some("crates/actor/bundle")),
    ("fraktor-actor-kernel", Some("crates/actor/kernel")),
    ("fraktor-actor-kernel-domain", Some("crates/actor/kernel-domain")),
    ("fraktor-actor-adaptor-std", Some("crates/actor/adaptor-std")),
    ("fraktor-testkit", Some("crates/actor/testkit")),
    ("fraktor-testkit-typed", Some("crates/actor/testkit-typed")),
    ("fraktor-config-domain", Some("crates/config/domain")),
    ("fraktor-edge", Some("crates/edge/bundle")),
    ("fraktor-persistence-adaptor-tokio", Some("crates/persistence/adaptor-tokio")),
    ("fraktor-remote-kernel-domain", Some("crates/remote/kernel-domain")),
    ("fraktor-stream-adaptor-deflate", Some("crates/stream/adaptor-deflate")),
    ("demo-domain", None),
    ("fraktor-", None),
    ("fraktor-bundle", None),
    ("fraktor-actor-bundle", None),
    ("fraktor-Actor-kernel", None),
    ("fraktor--kernel", None),
  ] {
    assert_eq!(expected_crate_dir(pkg).as_deref(), expected, "pkg={pkg}");
  }
}

#[test]
fn pure_verdicts_cover_all_boolean_inputs() {
  assert_eq!(member_verdict(true, true), MemberVerdict::Valid);
  assert_eq!(member_verdict(true, false), MemberVerdict::WrongDirectory);
  assert_eq!(member_verdict(false, true), MemberVerdict::InvalidPackageName);
  assert_eq!(member_verdict(false, false), MemberVerdict::InvalidPackageName);

  assert_eq!(tracked_path_verdict(true, false), TrackedPathVerdict::InWorkspaceMember);
  assert_eq!(tracked_path_verdict(true, true), TrackedPathVerdict::InWorkspaceMember);
  assert_eq!(tracked_path_verdict(false, true), TrackedPathVerdict::StrayWithReplacement);
  assert_eq!(tracked_path_verdict(false, false), TrackedPathVerdict::StrayUnknown);

  for has_ref in [false, true] {
    for listed in [false, true] {
      for count_matches in [false, true] {
        let expected = match (has_ref, listed) {
          | (false, false) => RefVerdict::Clean,
          | (true, false) => RefVerdict::UnlistedReference,
          | (false, true) => RefVerdict::StaleAllowlistEntry,
          | (true, true) if count_matches => RefVerdict::Allowed,
          | (true, true) => RefVerdict::CountMismatch,
        };
        assert_eq!(ref_verdict(has_ref, listed, count_matches), expected);
      }
    }
  }

  for m in [false, true] {
    for s in [false, true] {
      for u in [false, true] {
        for a in [false, true] {
          for c in [false, true] {
            let expected = if m && s && u && a && c { GuardVerdict::Pass } else { GuardVerdict::Fail };
            assert_eq!(guard_verdict(m, s, u, a, c), expected);
          }
        }
      }
    }
  }
}
