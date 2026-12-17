// SPDX-License-Identifier: Apache-2.0
use pr_readiness_domain::pr_readiness::Threads;

#[test]
fn unknown_requires_consistent_evidence() {
  let mut threads = Threads::default();
  assert_eq!(threads.verdict("UNKNOWN").0, "error");
  threads.page(2, vec![("a".into(), true)], true, Some("next")).unwrap();
  assert_eq!(threads.verdict("UNKNOWN").0, "error");
  threads.page(2, vec![("b".into(), true)], false, None).unwrap();
  assert_eq!(threads.verdict("UNKNOWN").0, "error");

  let mut single = Threads::default();
  single.page(1, vec![("a".into(), true)], false, None).unwrap();
  assert_eq!(single.verdict("UNKNOWN").0, "pending");
}
