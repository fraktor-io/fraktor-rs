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

//! An actor of a hand-driven system that a replay moves one step at a time.

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::dispatch::{RestartCause, SystemMessage};
use crate::kernel::execution_host::DropBoth;

/// An actor whose mailbox is suspended between the steps of a replay. So a run of
/// the system handles its system messages, such as those of a restart, alone.
pub(crate) struct SteppedActor(ActorRef);

impl SteppedActor {
  pub(crate) fn new(actor: ActorRef) -> Self {
    let stepped = Self(actor);
    stepped.send(SystemMessage::Suspend);
    stepped
  }

  fn send(&self, message: SystemMessage) {
    assert!(self.0.send_system_message(message).is_ok_and(|enqueued| enqueued), "the actor is alive");
  }

  /// Has the actor handle one message of its mailbox.
  pub(crate) fn receive(&self, system: &mut ActorSystem) {
    self.send(SystemMessage::Resume { cause: None });
    system.run_one();
    if self.0.is_mailbox_closed() {
      system.run_until_idle();
    } else {
      self.send(SystemMessage::Suspend);
    }
  }

  /// Restarts the actor as its supervisor would. The restart ends one of the two
  /// suspensions.
  pub(crate) fn restart(&self, system: &mut ActorSystem) {
    let causes = DropBoth::new(None, None);
    let cause = RestartCause { cause_name: "", message: Some("".into()), cause_type: "", causes, actor_path: None };
    self.send(SystemMessage::Suspend);
    self.send(SystemMessage::Recreate { cause });
    system.run_until_idle();
  }
}
