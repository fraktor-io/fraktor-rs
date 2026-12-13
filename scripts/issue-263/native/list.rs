// SPDX-License-Identifier: Apache-2.0

use portable_atomic::Ordering;

use super::{DoubleLinkedList, NEXT_LIST};
use crate::issue_263_checks as checks;

#[test]
fn native_list_id() {
  let take = || DoubleLinkedList::<u8>::new().list;
  NEXT_LIST.store(checks::EXHAUSTION_START, Ordering::Relaxed);
  checks::exhaustion(take, || NEXT_LIST.load(Ordering::Relaxed), Some(checks::LIST_PANIC));
  NEXT_LIST.store(checks::CARRY_START, Ordering::Relaxed);
  checks::carry(take);
  NEXT_LIST.store(checks::CARRY_START, Ordering::Relaxed);
  checks::concurrent(take);
}
