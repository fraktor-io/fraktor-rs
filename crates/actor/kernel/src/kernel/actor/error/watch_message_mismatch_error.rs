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

//! Why an actor cannot watch the same actor again with another message.

use alloc::string::String;
use core::error;
use core::fmt;

use crate::kernel::actor::actor_ref::ActorRef;

/// Why an actor cannot watch the same actor again with another message.
///
/// One registration carries one termination message, so `checkWatchingSame`
/// refuses a second `watch` or `watchWith` whose message differs from the first
/// (`dungeon/DeathWatch.scala:126-132`). The first registration stays. The watcher
/// has to call `unwatch` before it asks for another message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WatchMessageMismatchError {
  watcher: ActorRef,
  target: ActorRef,
  previous: Option<String>,
  requested: Option<String>,
}

impl WatchMessageMismatchError {
  /// Creates the error of `watcher`, which watches `target` with the message
  /// `previous` and asked for `requested`. `None` is the plain `Terminated`.
  pub(crate) const fn new(
    watcher: ActorRef,
    target: ActorRef,
    previous: Option<String>,
    requested: Option<String>,
  ) -> Self {
    Self { watcher, target, previous, requested }
  }
}

impl fmt::Display for WatchMessageMismatchError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "Watch({}, {}) termination message was not overwritten from [", self.watcher, self.target)?;
    write_option(formatter, self.previous.as_deref())?;
    formatter.write_str("] to [")?;
    write_option(formatter, self.requested.as_deref())?;
    formatter
      .write_str("]. If this was intended, unwatch first before using `watch` / `watchWith` with another message.")
  }
}

impl error::Error for WatchMessageMismatchError {}

/// Writes an optional termination message as Scala renders an `Option`.
fn write_option(formatter: &mut fmt::Formatter<'_>, message: Option<&str>) -> fmt::Result {
  match message {
    | Some(message) => write!(formatter, "Some({message})"),
    | None => formatter.write_str("None"),
  }
}
