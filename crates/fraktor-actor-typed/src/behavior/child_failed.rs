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

//! The signal that a child actor failed.

use core::convert::Infallible;

use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;

use crate::{actor_ref::ActorRef, behavior::Terminated};

/// Reports that a child actor stopped because it failed.
///
/// Mirrors `org.apache.pekko.actor.typed.ChildFailed`, which extends
/// `Terminated` with the cause of the failure. Two of them are equal when they
/// name the same actor and the same cause.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ChildFailed {
  terminated: Terminated,
  cause: FailureCause,
}

impl ChildFailed {
  /// Creates the failure of the child `actor_ref` names.
  pub fn new<T: 'static>(actor_ref: &ActorRef<T>, cause: FailureCause) -> Self {
    Self { terminated: Terminated::new(actor_ref), cause }
  }

  /// Returns the termination of the child.
  pub fn terminated(&self) -> &Terminated {
    &self.terminated
  }

  /// Returns the child that failed.
  pub fn actor_ref(&self) -> &ActorRef<Infallible> {
    self.terminated.actor_ref()
  }

  /// Returns the cause of the failure.
  pub fn cause(&self) -> &FailureCause {
    &self.cause
  }
}
