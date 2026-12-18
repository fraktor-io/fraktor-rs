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

//! Reply carrying the current child reference of a backoff supervisor.

use crate::kernel::actor::actor_ref::ActorRef;

/// Reply to [`GetCurrentChild`](super::GetCurrentChild) containing the current
/// supervised child, or `None` while the child is stopped.
///
/// Mirrors `org.apache.pekko.pattern.BackoffSupervisor.CurrentChild`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CurrentChild {
  actor_ref: Option<ActorRef>,
}

impl CurrentChild {
  /// Creates a reply holding `actor_ref`.
  pub fn new(actor_ref: Option<ActorRef>) -> Self {
    Self { actor_ref }
  }

  /// Returns the current child reference, if a child is running.
  pub fn actor_ref(&self) -> Option<&ActorRef> {
    self.actor_ref.as_ref()
  }
}
