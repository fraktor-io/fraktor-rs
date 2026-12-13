// SPDX-License-Identifier: Apache-2.0

use portable_atomic::Ordering;

use super::{next_actor_id, NEXT_ID};
use crate::issue_263_checks as checks;

#[test]
fn native_actor_id() {
  NEXT_ID.store(checks::EXHAUSTION_START, Ordering::Relaxed);
  checks::wrapping(next_actor_id);
  NEXT_ID.store(checks::CARRY_START, Ordering::Relaxed);
  checks::carry(next_actor_id);
  NEXT_ID.store(checks::CARRY_START, Ordering::Relaxed);
  checks::concurrent(next_actor_id);
}
