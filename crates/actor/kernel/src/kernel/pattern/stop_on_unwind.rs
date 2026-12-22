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

//! Stops an ask's reply address when the code that sends the question
//! unwinds.

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::dispatch::SystemMessage;

/// Stops the reply address it holds when dropped while still armed.
///
/// A factory that panics after keeping a clone of its reply address would
/// otherwise leave the address registered under `/temp` and open, with no
/// future to end it. The address ends as a stopped `PromiseActorRef` does.
pub(crate) struct StopOnUnwind {
  address: Option<ActorRef>,
}

impl StopOnUnwind {
  /// Arms the guard for `address`.
  pub(crate) const fn new(address: ActorRef) -> Self {
    Self { address: Some(address) }
  }

  /// Leaves the address open: the question was sent.
  pub(crate) fn disarm(mut self) {
    drop(self.address.take());
  }
}

impl Drop for StopOnUnwind {
  fn drop(&mut self) {
    if let Some(address) = self.address.take() {
      drop(address.send_system_message(SystemMessage::Terminate));
    }
  }
}
