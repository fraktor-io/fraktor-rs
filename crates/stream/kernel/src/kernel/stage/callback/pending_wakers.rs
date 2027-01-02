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

//! The waiters of settled feedbacks, woken when the stop is over.

use alloc::vec::Vec;
use core::{mem, task::Waker};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;

use super::FeedbackPromise;

/// Wakes its waiters when dropped, also while a panic unwinds, so that a `Drop` that panics
/// while the stage releases what its callbacks held does not leave a waiter asleep on a stored
/// outcome.
pub(crate) struct PendingWakers {
  wakers: DropOneByOne<Vec<Waker>>,
}

impl PendingWakers {
  pub(crate) const fn new() -> Self {
    Self { wakers: DropOneByOne(Vec::new()) }
  }

  pub(crate) fn push(&mut self, waker: Option<Waker>) {
    self.wakers.extend(waker);
  }
}

impl Drop for PendingWakers {
  fn drop(&mut self) {
    for waker in mem::take(&mut self.wakers) {
      FeedbackPromise::notify(Some(waker));
    }
  }
}
