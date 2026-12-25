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

//! The internal message that asks a guardian to stop one of its children.

use crate::kernel::actor::actor_ref::ActorRef;

/// The message a guardian takes to stop one of its own children.
///
/// Mirrors Pekko's `private[pekko] final case class StopChild(child: ActorRef)`
/// (`ActorRefProvider.scala:297`). `ActorSystem::stop` on a top-level child
/// sends it to that child's guardian as an ordinary message, and the guardian
/// stops the child in the order its own queue holds (`ActorRefProvider.scala:328`,
/// `:357`). A guardian the system was given is an ordinary actor and receives it
/// as an ordinary message, as a custom guardian does in Pekko.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct StopChild {
  /// The child to stop.
  pub(crate) child: ActorRef,
}

impl StopChild {
  /// Creates a stop request for `child`.
  pub(crate) const fn new(child: ActorRef) -> Self {
    Self { child }
  }
}
