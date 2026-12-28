// SPDX-License-Identifier: Apache-2.0

//! The end of the index range, which no caller of the public API reaches: it is `u64::MAX` calls away.

use super::ListIndexProbe;

const LAST: ListIndexProbe = ListIndexProbe { count: u64::MAX - 1, closed: false };

#[test]
fn the_probe_stops_when_the_count_is_full() {
  let mut probe = LAST;
  assert_eq!(probe.index(), Some(u64::MAX - 1));
  for present in [true, true, false] {
    probe.record(present);
    assert_eq!((probe.index(), probe.count()), (None, u64::MAX));
  }
}

#[test]
fn a_gap_before_the_full_count_is_no_element() {
  let mut probe = LAST;
  probe.record(false);
  assert_eq!((probe.index(), probe.count()), (None, u64::MAX - 1));
}
