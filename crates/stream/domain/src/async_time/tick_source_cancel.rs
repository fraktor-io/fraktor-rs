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

//! What a cancellation of a tick source does (`GraphStages.scala:268-272`).

/// The answer to one call of `Cancellable.cancel` on a tick source.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TickSourceCancel {
  /// The source was cancelled before. The call answers `false`.
  Refused,
  /// The first cancellation came before the start, and the start completes the source. The call answers `true`.
  AcceptedBeforeStart,
  /// The first cancellation of a started source, which has to complete now. The call answers `true`.
  AcceptedWhileRunning,
}

impl TickSourceCancel {
  /// Returns what `Cancellable.cancel` answers.
  #[must_use]
  pub const fn is_accepted(self) -> bool {
    !matches!(self, Self::Refused)
  }
}
