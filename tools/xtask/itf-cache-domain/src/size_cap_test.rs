// SPDX-License-Identifier: Apache-2.0
use super::{ratchet_verdict, size_cap_verdict, RatchetVerdict, SizeCapVerdict, TRACE_CAP_BYTES};

const CAP: u64 = TRACE_CAP_BYTES;

#[test]
fn a_trace_without_a_row_may_reach_the_cap() {
  for (bytes, expected) in [
    (None, SizeCapVerdict::Within),
    (Some(0), SizeCapVerdict::Within),
    (Some(CAP), SizeCapVerdict::Within),
    (Some(CAP + 1), SizeCapVerdict::Unlocked),
    (Some(u64::MAX), SizeCapVerdict::Unlocked),
  ] {
    for named in [true, false] {
      assert_eq!(size_cap_verdict(bytes, named, CAP, None), expected, "{bytes:?} {named}");
    }
  }
}

#[test]
fn a_row_holds_only_while_its_trace_needs_it() {
  for (bytes, ceiling, expected) in [
    (Some(CAP + 1), CAP + 1, SizeCapVerdict::Frozen),
    (Some(CAP + 1), CAP + 9, SizeCapVerdict::Frozen),
    (Some(CAP + 2), CAP + 1, SizeCapVerdict::CeilingExceeded),
    (Some(u64::MAX), u64::MAX, SizeCapVerdict::Frozen),
    (Some(CAP), CAP + 1, SizeCapVerdict::StaleRow),
    (None, CAP, SizeCapVerdict::NeedlessRow),
    (Some(CAP + 1), CAP, SizeCapVerdict::NeedlessRow),
    (Some(0), 0, SizeCapVerdict::NeedlessRow),
  ] {
    for named in [true, false] {
      assert_eq!(size_cap_verdict(bytes, named, CAP, Some(ceiling)), expected, "{bytes:?} {named} {ceiling}");
    }
  }
}

#[test]
fn a_row_without_its_trace_holds_while_a_manifest_names_it() {
  for ceiling in [CAP + 1, u64::MAX] {
    assert_eq!(size_cap_verdict(None, true, CAP, Some(ceiling)), SizeCapVerdict::Unfetched, "{ceiling}");
    assert_eq!(size_cap_verdict(None, false, CAP, Some(ceiling)), SizeCapVerdict::StaleRow, "{ceiling}");
  }
}

#[test]
fn a_ceiling_never_rises_above_the_base() {
  assert_eq!(ratchet_verdict(CAP + 1, None), RatchetVerdict::Added);
  assert_eq!(ratchet_verdict(CAP + 1, Some(CAP + 1)), RatchetVerdict::Held);
  assert_eq!(ratchet_verdict(CAP + 1, Some(u64::MAX)), RatchetVerdict::Held);
  assert_eq!(ratchet_verdict(CAP + 2, Some(CAP + 1)), RatchetVerdict::Raised);
}
