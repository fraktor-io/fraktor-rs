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

//! Failure returned when [`ActorSelection::resolve_one`](crate::kernel::actor::actor_selection::ActorSelection::resolve_one)
//! cannot identify a matching actor.

use alloc::boxed::Box;
use core::error::Error;
use core::fmt;

use crate::kernel::actor::actor_path::ActorPath;

/// The error returned when `ActorSelection::resolve_one` cannot identify an
/// actor for the selection.
///
/// Mirrors `org.apache.pekko.actor.ActorNotFound`: covers both an explicit
/// negative [`ActorIdentity`](crate::kernel::actor::ActorIdentity) reply and
/// an identification timeout.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct ActorNotFound {
  path: Box<ActorPath>,
}

impl ActorNotFound {
  pub(crate) fn new(path: ActorPath) -> Self {
    Self { path: Box::new(path) }
  }

  /// Returns the path of the selection that could not be resolved.
  pub fn path(&self) -> &ActorPath {
    &self.path
  }
}

impl fmt::Display for ActorNotFound {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "Actor not found for: {}", self.path)
  }
}

impl Error for ActorNotFound {}
