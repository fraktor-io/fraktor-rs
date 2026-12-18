// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Internal handling policy for messages arriving while the child is stopped.

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::message::Message;

/// Mirrors `org.apache.pekko.pattern.HandlingWhileStopped`.
#[derive(Clone)]
pub(crate) enum HandlingWhileStopped {
  /// Forward to dead letters (default).
  ForwardDeadLetters,
  /// Forward to a custom handler actor.
  ForwardTo(ActorRef),
  /// Reply directly to sender with a fixed message.
  ReplyWith(Message),
}
