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

//! The place of one task of the list in the count of the system's live work.

use crate::kernel::dispatch::mailbox::ReservationTracker;
use crate::kernel::sync::Arc;

/// One reservation of the system's live work, given back when it is dropped.
///
/// A [`MailboxRun`](crate::kernel::dispatch::mailbox::MailboxRun) holds a
/// reservation of its own. The other tasks of the list hold one through this,
/// from before they enter the list until the frame they ran in is left. A
/// task that is running, as the user guardian's decision about a failed child
/// is, is in no list and in no mailbox, and nobody could tell without it that
/// the end of the system still has to wait.
///
/// It is dropped outside every lock: the last reservation may complete the
/// end of the system and wake those who wait for it.
pub(crate) struct WorkShare(Arc<ReservationTracker>);

impl WorkShare {
  /// Takes a place in `count`, or returns `None` once the end of the system
  /// waits for no new work.
  pub(crate) fn take(count: &Arc<ReservationTracker>) -> Option<Self> {
    count.try_acquire().then(|| Self(Arc::clone(count)))
  }
}

impl Drop for WorkShare {
  fn drop(&mut self) {
    self.0.release();
  }
}
