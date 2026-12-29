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

//! The attachment of a mailbox to a calling-thread dispatcher.

use crate::kernel::{
  dispatch::{
    mailbox::{Mailbox, MailboxCell},
    pool::{LazyDispatcherExecutor, PoolAttachment},
  },
  sync::Arc,
};

impl<C: MailboxCell> Mailbox<C> {
  /// The mailbox, attached to its calling-thread `dispatcher`. Its runs stay on
  /// the thread that reserves them.
  pub(crate) fn with_calling_thread(mut self, dispatcher: &Arc<LazyDispatcherExecutor>) -> Self {
    self.attachment = Some(PoolAttachment::calling_thread(dispatcher));
    self
  }

  /// Returns the calling-thread dispatcher this mailbox is attached to.
  pub(crate) fn calling_thread_dispatcher(&self) -> Option<Arc<LazyDispatcherExecutor>> {
    self.attachment.as_ref().filter(|_| self.pool_slot.is_none()).and_then(PoolAttachment::dispatcher)
  }
}
