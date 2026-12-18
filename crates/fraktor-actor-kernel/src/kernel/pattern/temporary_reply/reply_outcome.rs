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

use crate::kernel::message::Message;
use crate::kernel::routing::AskTimeoutException;

/// How a temporary reply address ends, as Pekko's `PromiseActorRef` completes
/// its promise once (`pattern/AskSupport.scala` L514-704).
pub(crate) enum ReplyOutcome {
  /// The first message the address received.
  Reply(Message),
  /// The deadline passed before a reply.
  TimedOut(AskTimeoutException),
  /// The address stopped before a reply, which fails the ask with
  /// `ActorKilledException("Stopped")` (L711).
  Stopped,
}
