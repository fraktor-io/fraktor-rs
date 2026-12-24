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

//! The turn in which a task of the list runs.

use crate::kernel::dispatch::calling_thread::ManualExecutor;
use crate::kernel::dispatch::mailbox::MailboxCell;
use crate::kernel::sync::Arc;

/// Whose turn a running task is.
#[derive(Clone, Copy)]
pub(crate) enum TurnOf {
  /// The `/user` guardian's.
  User,
  /// That of another recipient without a mailbox, on a thread of the pool.
  Recipient((u64, u32)),
}

/// Keeps a nested drive from taking a second /user turn while this one runs,
/// and a second thread of the pool from delivering to the same recipient.
pub(crate) struct Turn<C: MailboxCell> {
  manual: Option<Arc<ManualExecutor<C>>>,
  of: TurnOf,
}

impl<C: MailboxCell> Turn<C> {
  /// The turn `of` that the caller has taken in the list of `manual`.
  pub(super) fn new(manual: &Arc<ManualExecutor<C>>, of: TurnOf) -> Self {
    Self { manual: Some(Arc::clone(manual)), of }
  }

  pub(crate) fn finish(mut self) -> bool {
    self.manual.take().is_some_and(|manual| manual.finish_turn(self.of))
  }
}

impl<C: MailboxCell> Drop for Turn<C> {
  fn drop(&mut self) {
    if let Some(manual) = self.manual.take() {
      manual.finish_turn(self.of);
    }
  }
}
