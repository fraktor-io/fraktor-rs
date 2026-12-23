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

use portable_atomic::{AtomicBool, Ordering};

/// Whether a settle at the end of a run can find anything to do, readable
/// without the executor's lock.
///
/// A settle acts only once the system's end or its fatal shutdown has been
/// asked for, or while the termination callbacks are driven (a settle turned
/// away then is owed to their drive). Both are raised inside the executor's
/// lock, in the same section as the change they announce. A run that reads
/// both lowered after its own section of that lock decides as the locked
/// settle would have decided right after that section: nothing to do. Pekko's
/// `Mailbox.run` ends a run without touching the system's tables either
/// (`Mailbox.scala:262-272`); the end moves on only once it is asked for
/// (`ActorSystem.scala:1120-1148`).
///
/// What else a ticket of the pool owes when it ends reads the attention for
/// the same reason (#94): the hand-over of the boundary's envelopes to the
/// pool, and the take of what the close of the system left for the call that
/// drove it. The close raises the attention itself.
///
/// A sender asks for the end through [`is_end_raised`](Self::is_end_raised)
/// (#105). It takes no lock, so that read and the raise are `SeqCst`, as
/// every access to the run it left in the mailbox is.
pub(crate) struct SettleAttention {
  end: AtomicBool,
  callbacks: AtomicBool,
}

impl SettleAttention {
  /// A running system: no end is asked for and no callback is driven.
  pub(crate) const fn new() -> Self {
    Self { end: AtomicBool::new(false), callbacks: AtomicBool::new(false) }
  }

  /// Records that the end or the fatal shutdown of the system has been asked
  /// for, or that the system closes. It is never lowered: the system goes on
  /// to terminate.
  pub(super) fn raise_end(&self) {
    self.end.store(true, Ordering::SeqCst);
  }

  /// Returns whether the end or the fatal shutdown of the system has been
  /// asked for, in the one order of all `SeqCst` accesses. The thread that
  /// has just left a run in its mailbox asks this: when it reads `false`, the
  /// end finds the run.
  pub(crate) fn is_end_raised(&self) -> bool {
    self.end.load(Ordering::SeqCst)
  }

  /// Records whether the termination callbacks are being driven.
  pub(super) fn set_callbacks(&self, driving: bool) {
    self.callbacks.store(driving, Ordering::Release);
  }

  /// Returns whether a settle can find anything to do.
  ///
  /// A run asks this after it has given back its place in the count of live
  /// work. When it reads that no end is asked for, the end finds the lower count
  /// (`ReservationTracker::release`).
  pub(super) fn needs_settle(&self) -> bool {
    self.is_end_raised() || self.callbacks.load(Ordering::Acquire)
  }
}
