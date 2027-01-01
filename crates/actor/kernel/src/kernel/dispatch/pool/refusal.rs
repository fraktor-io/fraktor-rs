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

//! A refusal that waits for a second try.

use core::mem;

use fraktor_actor_port::{RejectedExecution, Runnable};

use crate::kernel::execution_host::ignore_unwind;

/// What an executor said as it refused a task, without that task.
///
/// The executor of a user made the cause, whose `Drop` may panic. Pekko leaves the exception of an
/// attempt to the garbage collector when nobody reports it (`Dispatcher.scala:103-118, 146-171`), which
/// fails nobody. So the panic of that drop stays inside here.
pub(crate) struct Refusal(RejectedExecution);

impl Refusal {
  /// Takes the task out of `refused`.
  pub(crate) fn split(refused: RejectedExecution) -> (Runnable, Self) {
    let (task, refusal) = refused.split_task();
    (task, Self(refusal))
  }

  /// Returns the refusal for a report, which drops it from then on.
  pub(crate) fn into_rejection(mut self) -> RejectedExecution {
    self.take()
  }

  /// A refusal without a cause stays behind, and has nothing to drop.
  fn take(&mut self) -> RejectedExecution {
    mem::replace(&mut self.0, RejectedExecution::new(Runnable::new(|| {})))
  }
}

impl Drop for Refusal {
  fn drop(&mut self) {
    let refusal = self.take();
    ignore_unwind(|| drop(refusal));
  }
}
