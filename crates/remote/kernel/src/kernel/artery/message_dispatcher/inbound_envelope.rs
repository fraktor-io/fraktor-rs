// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! What the dispatcher reads of an arrived message.

use fraktor_actor_domain::actor::Address;
use fraktor_actor_kernel::kernel::{actor::actor_ref::ActorRef, message::Message};

/// A message from another system with its resolved references (`InboundEnvelope.scala:51-73`).
///
/// The recipient is always there, because Pekko's dispatcher takes no message without one
/// (`MessageDispatcher.scala:52`).
#[derive(Debug, Clone)]
pub struct InboundEnvelope {
  /// Who the message is for.
  pub recipient: ActorRef,
  /// The message.
  pub message: Message,
  /// Who sent it, when the message says so.
  pub sender: Option<ActorRef>,
  /// The address of the system that it came from, when that system is known already.
  pub origin: Option<Address>,
}
