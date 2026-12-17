// SPDX-License-Identifier: Apache-2.0
use pr_readiness_domain::Threads;

#[test]
fn unknown_without_blockers_stays_pending() {
  let mut threads = Threads::default();
  assert_eq!(threads.verdict("UNKNOWN").0, "pending");
  threads.page(2, vec![("a".into(), true)], true, Some("next")).unwrap();
  assert_eq!(threads.verdict("UNKNOWN").0, "pending");
  threads.page(2, vec![("b".into(), true)], false, None).unwrap();
  assert_eq!(threads.verdict("UNKNOWN").0, "pending");

  let mut single = Threads::default();
  single.page(1, vec![("a".into(), true)], false, None).unwrap();
  assert_eq!(single.verdict("UNKNOWN").0, "pending");
}
