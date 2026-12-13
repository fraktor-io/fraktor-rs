// SPDX-License-Identifier: Apache-2.0

use portable_atomic::Ordering;

use super::{next_spawn_name, NEXT_SPAWN};
use crate::issue_263_checks as checks;

#[test]
fn native_spawn_name() {
  NEXT_SPAWN.store(checks::EXHAUSTION_START, Ordering::Relaxed);
  checks::wrapping(next_spawn_name);
  NEXT_SPAWN.store(checks::CARRY_START, Ordering::Relaxed);
  checks::carry(next_spawn_name);
  NEXT_SPAWN.store(checks::CARRY_START, Ordering::Relaxed);
  checks::concurrent(next_spawn_name);
}
