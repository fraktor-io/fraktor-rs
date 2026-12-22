// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The message of a `schedule_once`, with its type erased.

use alloc::{boxed::Box, sync::Arc};
use core::any::Any;

/// The message a behavior passed to
/// [`ActorContext::schedule_once`](crate::context::ActorContext::schedule_once),
/// with its type erased, used once.
///
/// The context either delivers it to its target, as Pekko's
/// `ActorContextAdapter.scheduleOnce` sends it once through the system's
/// scheduler, or keeps it to show what was scheduled, as the test kit's
/// `Effect.Scheduled` does. Each is a move, so the message needs no `Clone`.
pub trait ScheduleOncePayload: Send {
  /// Returns the message, for a context that records what was scheduled.
  fn into_any(self: Box<Self>) -> Arc<dyn Any + Send + Sync>;

  /// Sends the message to its target.
  fn deliver(self: Box<Self>);
}
