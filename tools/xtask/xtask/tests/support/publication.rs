// SPDX-License-Identifier: Apache-2.0
use pr_readiness_domain::{admits, unknown, Journal, Status, SLOT_MS};

#[test]
fn ordinary_deferral_retains_the_original_exposure() {
  let mut j = Journal::default();
  for i in 0..83 {
    j.record(&i.to_string(), Status("success", "old".into()), true, false);
  }
  assert!(!admits(116, 0, SLOT_MS, j.outstanding() + 1, 11, false));
  j.unsent("0", &Status("success", "shared".into()), false);
  assert!(!j.can_send("0", false));
  assert!(j.can_send("0", true));
  assert_eq!(j.outstanding(), 83);
  j.record("1", Status("failure", "blocked".into()), true, true);
  assert_eq!(j.outstanding(), 82);
  assert!(admits(117, 0, SLOT_MS, 82, 0, false));
  assert!(!admits(118, 0, SLOT_MS, 82, 0, false));
  assert!(admits(118, 152000, SLOT_MS, 81, 0, true));
  assert!(!admits(118, 152001, SLOT_MS, 81, 0, true));
  j.record("0", unknown(), true, true);
  assert_eq!(j.outstanding(), 81);
}
#[test]
fn unconfirmed_correction_cannot_loop() {
  for launched in [false, true] {
    let mut j = Journal::default();
    j.record("a", Status("success", "old".into()), true, false);
    if launched {
      j.record("a", unknown(), false, true);
    } else {
      j.unsent("a", &unknown(), true);
    }
    assert!(j.needs_repair() && !j.can_send("a", true) && !j.can_send("a", false));
    assert!(j.history["a"].last().unwrap().contains("stale success possible"));
    assert_eq!(j.outstanding(), 0);
    assert!(Journal::default().can_send("a", false));
  }
}
