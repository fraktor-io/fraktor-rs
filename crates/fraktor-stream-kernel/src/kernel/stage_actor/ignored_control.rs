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

//! `PoisonPill` and `Kill` sent to a stream function reference (`GraphStage.scala:259-268`,
//! `ActorRefSource.scala:79-84`).

use fraktor_actor_kernel::kernel::{
  actor::{Kill, PoisonPill},
  message::Message,
};

/// Recognises the control messages a function reference logs and ignores, since it is not a real
/// actor.
pub(crate) struct IgnoredControl;

impl IgnoredControl {
  /// Returns the name of the ignored control message, or `None` for any other message.
  pub(crate) fn of(message: &Message) -> Option<&'static str> {
    if message.is::<PoisonPill>() {
      Some("PoisonPill")
    } else if message.is::<Kill>() {
      Some("Kill")
    } else {
      None
    }
  }
}
