// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! What follows the end of a question to a DNS client.

use super::QuestionOutcome;

#[cfg(test)]
#[path = "question_step_test.rs"]
mod tests;

/// What follows the end of a question to a DNS client.
///
/// Mirrors `receive` of `AsyncDnsResolver.RequestIdInjector`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QuestionStep {
  /// Release the id and hand the answer on.
  ReleaseAndAnswer,
  /// Keep the id and ask again with another one.
  AskAgain,
  /// Hand the failure on, keep the id, and ask the client to drop the question.
  FailAndDrop,
}

impl QuestionStep {
  /// Returns what follows `outcome`.
  #[must_use]
  pub const fn after(outcome: QuestionOutcome) -> Self {
    match outcome {
      | QuestionOutcome::Answered => Self::ReleaseAndAnswer,
      | QuestionOutcome::DuplicateId => Self::AskAgain,
      | QuestionOutcome::Failed | QuestionOutcome::Unexpected => Self::FailAndDrop,
    }
  }
}
