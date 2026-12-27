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

use super::StartupOutcome;

/// Holds the first participants of a test back until all of them are there
/// (`Conductor.scala:436,485-497`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(in crate::testconductor) struct StartupGate {
  /// The participants to wait for, or 0 once the startup is over.
  pub(in crate::testconductor) initial_participants: u32,
}

impl StartupGate {
  pub(in crate::testconductor) const fn new(initial_participants: u32) -> Self {
    Self { initial_participants }
  }

  /// A client registers beside `others` registered ones. `is_known` tells that its name is taken.
  pub(in crate::testconductor) const fn register(self, is_known: bool, others: u32) -> (Self, StartupOutcome) {
    let over = Self { initial_participants: 0 };
    if is_known {
      if self.initial_participants > 0 {
        (over, StartupOutcome::RejectAll)
      } else {
        (over, StartupOutcome::RejectNew)
      }
    } else if self.initial_participants == 0 {
      (over, StartupOutcome::Admit)
    } else if others == self.initial_participants - 1 {
      (over, StartupOutcome::ReleaseAll)
    } else {
      (self, StartupOutcome::Wait)
    }
  }
}
