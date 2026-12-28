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

//! Classification of downstream cancellation cause (`GraphStage.scala:942-946`).

/// Distinguishes normal completion/cancel causes from failure causes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CancelCauseKind {
  /// `SubscriptionWithCancelException.NoMoreElementsNeeded`.
  NoMoreElementsNeeded,
  /// `SubscriptionWithCancelException.StageWasCompleted`.
  StageWasCompleted,
  /// Any other failure cause.
  Failure,
}

impl CancelCauseKind {
  /// Returns `true` for the normal cancel causes `NoMoreElementsNeeded` and `StageWasCompleted`
  /// (`DoOnCancel.scala:48`).
  #[must_use]
  pub const fn is_normal_cancellation(self) -> bool {
    match self {
      | Self::NoMoreElementsNeeded | Self::StageWasCompleted => true,
      | Self::Failure => false,
    }
  }
}
