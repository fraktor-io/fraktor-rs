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

//! The run of a mailbox that waits in the mailbox itself.

use fraktor_actor_kernel_domain::dispatch::mailbox::WaitingRunWord;
use portable_atomic::{AtomicU32, Ordering};

/// Whether the run of a mailbox waits in the mailbox for a thread of its
/// executor, in one atomic word (#105).
///
/// Whoever takes the run owns it and its reservation, so the thread that runs
/// the mailbox, a thread that drops it unrun, and the close of the mailbox all
/// try without a lock, and one of them gets it. Only the holder of the
/// scheduled bit leaves a run, and no run waits here while it does.
///
/// Every access is `SeqCst`. A sender leaves its run here and then reads
/// whether the mailbox has closed. A close first records that and then takes
/// what waits here. No lock orders the two sides, and in the one order of all
/// `SeqCst` accesses at least one of them sees the other.
///
/// The protocol is `specs/impl/dispatcher_direct_run_impl.qnt`.
pub(super) struct WaitingRun(AtomicU32);

impl WaitingRun {
  pub(super) const fn new() -> Self {
    Self(AtomicU32::new(WaitingRunWord::new().raw()))
  }

  fn load(&self) -> WaitingRunWord {
    WaitingRunWord::from_raw(self.0.load(Ordering::SeqCst))
  }

  /// Lets runs wait here from now on, as the actor comes into the table of
  /// its system.
  pub(super) fn enter_table(&self) {
    self.0.fetch_or(WaitingRunWord::IN_TABLE, Ordering::SeqCst);
  }

  /// Returns whether a run may wait here.
  pub(super) fn is_in_table(&self) -> bool {
    self.load().is_in_table()
  }

  /// Returns whether a run waits here.
  pub(super) fn is_waiting(&self) -> bool {
    self.load().is_waiting()
  }

  /// Leaves a run here. The actor is in the table, and no other run waits.
  pub(super) fn leave(&self) {
    let before = WaitingRunWord::from_raw(self.0.fetch_or(WaitingRunWord::WAITING, Ordering::SeqCst));
    debug_assert!(before.is_in_table(), "a run is left where the end of the system does not look");
    debug_assert!(!before.is_waiting(), "a run waits while another one is left");
  }

  /// Takes the run that waits here, and returns whether there was one.
  pub(super) fn take(&self) -> bool {
    WaitingRunWord::from_raw(self.0.fetch_and(!WaitingRunWord::WAITING, Ordering::SeqCst)).is_waiting()
  }
}
