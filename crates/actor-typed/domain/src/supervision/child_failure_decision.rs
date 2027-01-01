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

//! Pure decision of a typed parent about a failed child
//! (`ActorAdapter.scala:236-270`).

#[cfg(test)]
#[path = "child_failure_decision_test.rs"]
mod tests;

/// What a typed parent does with a child that failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChildFailureDecision {
  /// Stop the child.
  Stop,
  /// Restart the child.
  Restart,
}

impl ChildFailureDecision {
  /// Decides for a child that failed.
  ///
  /// The child stops when its typed supervision has already handled the
  /// failure (`ActorAdapter.scala:240-243`), when it is a typed actor
  /// (`:262-263`), or when the classic `defaultDecider` stops it. Every other
  /// failure of a classic child restarts it, also one that `defaultDecider`
  /// does not match because it is not an `Exception`: `classicSupervisorDecider`
  /// answers `Restart` there instead of escalating (`:55-58`, `:264-265`).
  #[must_use]
  pub const fn decide(supervised_failure: bool, typed_child: bool, default_decider_stops: bool) -> Self {
    if supervised_failure || typed_child || default_decider_stops {
      Self::Stop
    } else {
      Self::Restart
    }
  }

  /// Decides whether the parent logs the failure of a child.
  ///
  /// The parent stays silent about a failure that the typed supervision of the
  /// child has already handled, because that supervision has logged it if its
  /// strategy says so (`ActorAdapter.scala:240-243`). It logs every other
  /// failure, for a typed and for a classic child (`:244-261`).
  #[must_use]
  pub const fn should_parent_log(supervised_failure: bool) -> bool {
    !supervised_failure
  }
}
