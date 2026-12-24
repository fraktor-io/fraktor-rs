// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use core::time::Duration;

use portable_atomic::{AtomicBool, AtomicU64, Ordering};

/// A lower bound of the earliest deadline among the executor's timers,
/// readable without the executor's lock.
///
/// It is written only under the lock: every timer put in an index lowers
/// it, and a look at the indexes sets it to the earliest deadline found
/// there. A timer that is removed leaves it lower than the earliest, which
/// costs one more look but never hides a due timer.
///
/// A caller that sleeps until the earliest timer is due has to hear of an
/// earlier one ([`take_lowered`](Self::take_lowered)). It looks at the indexes
/// before it sleeps, so the bound is exact then.
pub(super) struct TimerFloor {
  nanos: AtomicU64,
  lowered: AtomicBool,
}

impl TimerFloor {
  const NONE: u64 = u64::MAX;

  pub(super) const fn new() -> Self {
    Self { nanos: AtomicU64::new(Self::NONE), lowered: AtomicBool::new(false) }
  }

  /// Lowers the bound for a timer due at `deadline`.
  pub(super) fn lower(&self, deadline: Duration) {
    let bound = Self::bound(deadline.as_nanos());
    if self.nanos.fetch_min(bound, Ordering::Release) > bound {
      self.lowered.store(true, Ordering::Release);
    }
  }

  /// Returns whether a timer has become the earliest since this was last
  /// asked.
  pub(super) fn take_lowered(&self) -> bool {
    self.lowered.load(Ordering::Acquire) && self.lowered.swap(false, Ordering::AcqRel)
  }

  /// Sets the bound to `earliest`, the earliest deadline the indexes hold.
  pub(super) fn set(&self, earliest: Option<Duration>) {
    self.nanos.store(earliest.map_or(Self::NONE, |at| Self::bound(at.as_nanos())), Ordering::Release);
  }

  /// Returns whether no timer is indexed at all.
  pub(super) fn is_empty(&self) -> bool {
    self.nanos.load(Ordering::Acquire) == Self::NONE
  }

  /// Returns whether a timer may be due by `now`; `false` means every
  /// indexed deadline is later than `now`.
  pub(super) fn may_be_due(&self, now: Duration) -> bool {
    Self::reaches(self.nanos.load(Ordering::Acquire), Self::bound(now.as_nanos()))
  }

  /// The bound of an instant `nanos` nanoseconds from the clock's origin:
  /// the instant itself, or just below `NONE` for one past `u64::MAX`
  /// nanoseconds (some 584 years), so that `NONE` keeps meaning "no timer".
  fn bound(nanos: u128) -> u64 {
    if nanos < Self::NONE as u128 {
      nanos as u64
    } else {
      Self::NONE - 1
    }
  }

  /// Returns whether a clock at the bound `now` has reached `floor`.
  fn reaches(floor: u64, now: u64) -> bool {
    now >= floor
  }
}
