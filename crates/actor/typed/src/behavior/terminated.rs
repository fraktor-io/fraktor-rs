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

//! The signal that a watched actor stopped.

use core::convert::Infallible;

use crate::actor_ref::ActorRef;

/// Reports that a watched actor stopped.
///
/// Mirrors `org.apache.pekko.actor.typed.Terminated`. Two terminations are
/// equal when they name the same actor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Terminated {
  actor_ref: ActorRef<Infallible>,
}

impl Terminated {
  /// Creates the termination of the actor `actor_ref` names.
  pub fn new<T: 'static>(actor_ref: &ActorRef<T>) -> Self {
    Self { actor_ref: actor_ref.to_nothing() }
  }

  /// Returns the actor that stopped.
  pub fn actor_ref(&self) -> &ActorRef<Infallible> {
    &self.actor_ref
  }
}
