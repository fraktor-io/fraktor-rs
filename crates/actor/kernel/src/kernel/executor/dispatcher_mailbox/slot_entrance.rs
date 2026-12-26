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

//! The way of the threads of the executors into a system.

use crate::kernel::dispatch::mailbox::{HandledRun, MailboxRun};
use crate::kernel::dispatch::pool::{ExecutorLink, SlotRunner};
use crate::kernel::executor::{ActorCell, Executor};
use crate::kernel::sync::{arc_dyn, Arc, Weak};

/// Lets a thread into a system that may be gone, for a ticket of the list. A
/// ticket that outlives its system does nothing.
pub(super) struct SlotEntrance(Weak<Executor>);

impl SlotEntrance {
  pub(super) fn new(system: Weak<Executor>) -> Self {
    Self(system)
  }
}

impl SlotRunner<ActorCell> for SlotEntrance {
  fn run_ticket(&self, slot: usize) {
    if let Some(system) = self.0.upgrade() {
      Executor::lend(&system, |system| system.run_ticket(slot));
    }
  }

  fn run_mailbox(&self, run: MailboxRun<ActorCell>) -> Option<HandledRun<ActorCell>> {
    let system = self.0.upgrade()?;
    Executor::lend(&system, |system| system.run_handed_mailbox(run))
  }

  fn follow_up(&self, again: Option<MailboxRun<ActorCell>>, link: &ExecutorLink<ActorCell>) {
    if let Some(system) = self.0.upgrade() {
      Executor::lend(&system, |system| system.follow_handed_run(again, link));
    }
  }

  fn hold(&self) -> Option<Arc<dyn SlotRunner<ActorCell>>> {
    let system = self.0.upgrade()?;
    Some(arc_dyn(HeldEntrance(system), |held| held))
  }
}

/// Lets a thread into a system that an attached mailbox keeps, so that a run
/// does not ask whether the system still exists (#101).
struct HeldEntrance(Arc<Executor>);

impl SlotRunner<ActorCell> for HeldEntrance {
  fn run_ticket(&self, slot: usize) {
    Executor::lend(&self.0, |system| system.run_ticket(slot));
  }

  fn run_mailbox(&self, run: MailboxRun<ActorCell>) -> Option<HandledRun<ActorCell>> {
    Executor::lend(&self.0, |system| system.run_handed_mailbox(run))
  }

  fn follow_up(&self, again: Option<MailboxRun<ActorCell>>, link: &ExecutorLink<ActorCell>) {
    Executor::lend(&self.0, |system| system.follow_handed_run(again, link));
  }

  fn hold(&self) -> Option<Arc<dyn SlotRunner<ActorCell>>> {
    Some(arc_dyn(Self(Arc::clone(&self.0)), |held| held))
  }
}
