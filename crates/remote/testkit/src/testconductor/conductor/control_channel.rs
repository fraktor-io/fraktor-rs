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

use std::sync::{
  atomic::{AtomicBool, Ordering},
  Arc,
};

use fraktor_actor_kernel::kernel::actor::{actor_ref::ActorRef, PoisonPill};

use super::{ClientGone, Hello};
use crate::testconductor::messages::{ClientOp, ServerOp};

/// The connection of a client and the controller in memory (`RemoteConnection.scala`).
#[derive(Clone, Debug)]
pub(in crate::testconductor) struct ControlChannel {
  server: ActorRef,
  client: ActorRef,
  open: Arc<AtomicBool>,
}

impl ControlChannel {
  pub(super) fn new(server: ActorRef, client: ActorRef) -> Self {
    Self { server, client, open: Arc::new(AtomicBool::new(true)) }
  }

  /// Returns whether the channel is open, and closes it.
  fn take_open(&self) -> bool {
    self.open.swap(false, Ordering::AcqRel)
  }

  fn is_open(&self) -> bool {
    self.open.load(Ordering::Acquire)
  }

  pub(in crate::testconductor) fn introduce(&self, hello: Hello) {
    if self.is_open() {
      self.server.tell(hello, self.server.no_sender());
    }
  }

  pub(in crate::testconductor) fn write_to_server(&self, operation: ServerOp) {
    if self.is_open() {
      self.server.tell(operation, self.server.no_sender());
    }
  }

  pub(super) fn write_to_client(&self, operation: ClientOp) {
    if self.is_open() {
      self.client.tell(operation, self.client.no_sender());
    }
  }

  /// The client closes the channel (`Conductor.scala:276-282`).
  pub(in crate::testconductor) fn close_from_client(&self) {
    if self.take_open() {
      self.server.tell(ClientGone, self.server.no_sender());
    }
  }

  /// The controller side closes the channel, which stops the client (`Player.scala:381-386`).
  pub(super) fn close_from_server(&self) {
    if self.take_open() {
      self.client.tell(PoisonPill, self.client.no_sender());
    }
  }
}
