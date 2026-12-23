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

//! Whether supervisors inside an effector may restart.

/// Refuses the restarts of supervisors while an effector runs the code of its aggregate.
///
/// Only for `EventSourcedEffector` of `fraktor-persistence-typed`, which needs it until #2533 is
/// done and it goes away: a restart inside the effector would go on with an old state. The gate of
/// every other actor stays [`Open`](Self::Open).
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum EffectorRestartGate {
  /// Supervisors restart.
  #[default]
  Open,
  /// Supervisors do not restart, and none has tried to.
  Closed,
  /// Supervisors do not restart, and at least one has tried to.
  Refused,
}

impl EffectorRestartGate {
  /// Returns whether a supervisor that decided to restart may do so, and records a refusal.
  pub(crate) fn admits(&mut self) -> bool {
    if *self == Self::Open {
      return true;
    }
    *self = Self::Refused;
    false
  }
}
