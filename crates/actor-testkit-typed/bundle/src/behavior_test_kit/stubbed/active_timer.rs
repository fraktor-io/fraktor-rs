// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! One active timer of a stubbed actor.

use std::sync::Arc;

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_actor_typed_kernel::timer::TimerMode;

/// An active timer: how to send its message to the actor, and its mode.
///
/// An entry sends its own message, so the timers do not name the message type, and a child that
/// started with its message type erased hands its timers to its test kit.
#[derive(Clone)]
pub(crate) struct ActiveTimer {
  /// Holds the message. It is dropped by itself, because its entry may be the last to hold the key too,
  /// and both are values of the user.
  send: DropOneByOne<Option<Arc<dyn Fn() + Send + Sync>>>,
  pub(crate) mode: TimerMode,
}

impl ActiveTimer {
  pub(crate) fn new(send: Arc<dyn Fn() + Send + Sync>, mode: TimerMode) -> Self {
    Self { send: DropOneByOne(Some(send)), mode }
  }

  /// Sends the message to the actor.
  pub(crate) fn send(&self) {
    if let Some(send) = &*self.send {
      send();
    }
  }
}
