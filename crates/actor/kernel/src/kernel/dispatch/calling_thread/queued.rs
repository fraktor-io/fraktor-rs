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

//! What follows once a task was put into the list of work.

use crate::kernel::dispatch::calling_thread::CountedTask;

/// What follows once a task was put into the list.
#[must_use]
pub(crate) enum Queued<C> {
  /// The executor of this slot gets a ticket.
  Ticket(usize),
  /// The first task a caller can drive by hand has come, so whoever waits for
  /// one is woken.
  Wake,
  Nothing,
  /// The list has refused the task, which goes back to the caller. It counts
  /// until then: the place of the last work can complete the end of the system,
  /// and that calls out of the system as well.
  Refused(CountedTask<C>),
}

impl<C> Queued<C> {
  /// The list has taken a task that runs on the executor of `slot`, or that a
  /// caller drives, who had none to drive before if it `became_ready`.
  pub(crate) fn taken(slot: Option<usize>, became_ready: bool) -> Self {
    match slot {
      | Some(slot) => Self::Ticket(slot),
      | None if became_ready => Self::Wake,
      | None => Self::Nothing,
    }
  }
}
