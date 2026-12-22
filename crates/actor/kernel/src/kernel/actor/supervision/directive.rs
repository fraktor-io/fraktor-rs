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

//! What a supervisor decides for a failed child.

use fraktor_actor_kernel_domain::supervision::SupervisionDirective;

/// The action a supervisor takes for a child that threw while handling a
/// message.
///
/// Mirrors `org.apache.pekko.actor.SupervisorStrategy.Directive`: it resumes
/// the failed child without recreating it, restarts it, stops it, or escalates
/// the failure to the deciding parent's own parent.
///
/// A resume reaches only the child that failed: its instance and state are
/// kept, its lifecycle hooks do not run, and the siblings are left alone.
/// An escalation carries the child's original failure, and the deciding parent
/// publishes no error for it; its parent publishes the error when it resumes,
/// restarts, or stops it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Directive {
  /// Resume message processing for the failed child without recreating it.
  Resume,
  /// Re-create the child from its recipe and run its `post_restart`.
  Restart,
  /// Stop the child and tell its watchers.
  Stop,
  /// Hand the child's failure to the deciding parent's own parent, which
  /// decides for the deciding parent with the child's original cause.
  Escalate,
}

impl Directive {
  /// Converts this directive into its pure domain representation.
  pub(crate) const fn to_domain(self) -> SupervisionDirective {
    match self {
      | Self::Resume => SupervisionDirective::Resume,
      | Self::Restart => SupervisionDirective::Restart,
      | Self::Stop => SupervisionDirective::Stop,
      | Self::Escalate => SupervisionDirective::Escalate,
    }
  }
}
