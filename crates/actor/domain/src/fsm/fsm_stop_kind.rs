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

//! Stop-reason classification for pure FSM termination judgments.

/// Classification of an FSM stop reason without heap-allocated cause payloads.
///
/// Mirrors `org.apache.pekko.actor.FSM.Reason` (`Normal`, `Shutdown`,
/// `Failure`) for pure domain judgments and formal verification.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FsmStopKind {
  /// Normal stop requested by a state function.
  Normal,
  /// External stop or restart reaching `postStop`.
  Shutdown,
  /// Failure stop or transition into a state with no state function.
  Failure,
}
