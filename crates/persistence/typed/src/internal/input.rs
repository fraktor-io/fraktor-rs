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

//! What the aggregate handles now or after the store has answered.

use alloc::boxed::Box;
use core::any::Any;

use fraktor_actor_typed::behavior::{Behavior, Signal};

/// One input of the aggregate, in the order of arrival.
pub(crate) enum Input<M: 'static> {
  /// A command of the aggregate's own protocol.
  Command(M),
  /// A message of another type, for an interceptor inside the aggregate's behavior.
  Erased(Box<dyn Any + Send>),
  /// A signal. Only a `PoisonPill` waits with the commands, and it never overflows the stash.
  Signal(Signal),
  /// The stopped behavior that a signal returned during a write. It follows the write and the
  /// commands that waited then, as a `PoisonPill` does.
  Stop(Behavior<M>),
}

impl<M: 'static> Input<M> {
  /// Returns whether this is a command, which counts against the stash capacity.
  pub(crate) const fn is_command(&self) -> bool {
    matches!(self, Self::Command(_) | Self::Erased(_))
  }

  /// Returns whether the aggregate stops once it reaches this input.
  pub(crate) const fn requests_stop(&self) -> bool {
    matches!(self, Self::Signal(Signal::PoisonPill) | Self::Stop(_))
  }
}
