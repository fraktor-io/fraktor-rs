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

//! Result of applying a `Watch` or `Unwatch` message to a [`super::FunctionRefState`].

/// Outcome of mutating a function reference's `watched_by` table under
/// Pekko's `FunctionRef` rules (`ActorRef.scala:966-1026`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in super::super) enum FunctionWatchOutcome {
  /// Accepted, already present, or ignored on a non-live `/system` function ref.
  Done,
  /// Target is stopped and `Watch` should be answered immediately with
  /// `DeathWatchNotification`.
  AnswerTerminated,
  /// Externally triggered watch/unwatch targeting another actor on an actor's
  /// `FunctionRef` (`ActorRef.scala:979-984`, `:1013-1018`).
  WarnExternal,
  /// Illegal self or mismatched watch/unwatch on an actor's `FunctionRef`
  /// (`ActorRef.scala:985-988`, `:1019-1022`).
  ErrorIllegal,
}
