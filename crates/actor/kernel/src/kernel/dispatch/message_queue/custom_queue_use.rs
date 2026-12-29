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

//! One use of the queue that a mailbox type of the user made.

use core::ops::Deref;

use crate::kernel::dispatch::message_queue::{CustomQueue, MessageQueue};

/// One use of a [`CustomQueue`], which keeps the queue until it ends.
pub(crate) struct CustomQueueUse<'a> {
  custom: &'a CustomQueue,
  queue: &'a dyn MessageQueue,
}

impl<'a> CustomQueueUse<'a> {
  /// Wraps the `queue` that the caller has entered.
  pub(super) fn new(custom: &'a CustomQueue, queue: &'a dyn MessageQueue) -> Self {
    Self { custom, queue }
  }
}

impl<'a> Deref for CustomQueueUse<'a> {
  type Target = dyn MessageQueue + 'a;

  fn deref(&self) -> &Self::Target {
    self.queue
  }
}

impl Drop for CustomQueueUse<'_> {
  fn drop(&mut self) {
    self.custom.leave();
  }
}
