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

//! The class of a message sent to an actor-ref source (`ActorRefSource.scala:98-109`,
//! `ActorRefBackpressureSource.scala:62-84`).

use super::CompletionStrategyKind;

/// What a message sent to `Source.actorRef` means to the stage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActorRefMessageClass {
  /// The `failureMatcher` matched: the stage fails.
  Failure,
  /// The `completionMatcher` matched with [`CompletionStrategyKind::Draining`].
  CompleteDraining,
  /// The `completionMatcher` matched with [`CompletionStrategyKind::Immediately`].
  CompleteImmediately,
  /// Neither matcher matched: the message is a data element.
  Element,
}

impl ActorRefMessageClass {
  /// Classifies a message: the failure matcher is asked first, then the completion matcher, and
  /// only a message neither matches is an element.
  #[must_use]
  pub const fn classify(failure_matched: bool, completion: Option<CompletionStrategyKind>) -> Self {
    if failure_matched {
      Self::Failure
    } else {
      match completion {
        | Some(CompletionStrategyKind::Draining) => Self::CompleteDraining,
        | Some(CompletionStrategyKind::Immediately) => Self::CompleteImmediately,
        | None => Self::Element,
      }
    }
  }
}
