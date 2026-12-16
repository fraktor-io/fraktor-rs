// SPDX-License-Identifier: Apache-2.0

#[test]
fn budget_parsing_and_saturation() {
  use draft_ready_domain::admission::{Budget, Verdict};
  assert_eq!(Budget::new("", 0).cap(), Some(10));
  assert_eq!(Budget::new("4294967295", 0).cap(), Some(u32::MAX));
  assert_eq!(Budget::new("1", 2).admit(false), Verdict::AtCapacity);
  assert_eq!(Budget::new("0", 0).admit(false), Verdict::AtCapacity);
  assert_eq!(Budget::new("4294967296", 0).admit(false), Verdict::InvalidCap);
}
