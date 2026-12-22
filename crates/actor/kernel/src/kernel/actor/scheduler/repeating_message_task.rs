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

//! Body of a repeating message reservation.

use super::{RepeatControl, SchedulerTask};
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::message::Message;

/// Sends `message` to `receiver` each round and stops the repetition once
/// `receiver` has terminated, as Pekko's `receiver ! message; if
/// (receiver.isTerminated) throw SchedulerException(...)` does.
pub(crate) struct RepeatingMessageTask {
  receiver: ActorRef,
  message: Message,
  sender: ActorRef,
}

impl RepeatingMessageTask {
  pub(crate) const fn new(receiver: ActorRef, message: Message, sender: ActorRef) -> Self {
    Self { receiver, message, sender }
  }
}

impl SchedulerTask for RepeatingMessageTask {
  fn run(&self) {
    self.receiver.send_message(self.message.clone(), self.sender.clone());
  }

  fn run_repeating(&self) -> RepeatControl {
    self.run();
    if self.receiver.mailbox_is_closed() {
      RepeatControl::Stop
    } else {
      RepeatControl::Continue
    }
  }
}
