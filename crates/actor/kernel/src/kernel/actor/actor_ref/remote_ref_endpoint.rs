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

//! Where a handle to an actor of another system sends its messages.

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::dispatch::SystemMessage;
use crate::kernel::message::Message;

/// What a reference to an actor of another system does with what it is sent.
///
/// Mirrors the two sends of `RemoteActorRef` (`RemoteActorRefProvider.scala:785-813`). The provider
/// that makes the reference implements it on top of its transport.
///
/// Both methods run on the thread of the sender, and no lock of the system is held. As the original
/// catches what its transport throws (`RemoteActorRefProvider.scala:766-774`), an implementation deals
/// with a failed send itself.
pub trait RemoteRefEndpoint: Send + Sync {
  /// Sends `message` to `recipient`. The sender can be
  /// [`no_sender`](crate::kernel::actor::actor_ref::ActorRef::no_sender).
  fn send(&self, recipient: &ActorRef, message: Message, sender: ActorRef);

  /// Sends the system message `message` to `recipient`.
  fn send_system_message(&self, recipient: &ActorRef, message: SystemMessage);
}
