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

//! The replies to the questions of one attempt.

use super::{AttemptVerdict, QuestionReply};

#[cfg(test)]
#[path = "attempt_replies_test.rs"]
mod tests;

/// The replies to the up to two questions of one attempt.
///
/// Mirrors `resolvedFut` of `AsyncDnsResolver.DnsResolutionActor`, which waits for the IPv4 answer first
/// and for the IPv6 answer after it. An attempt for service records has only a first question.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AttemptReplies {
  first: QuestionReply,
  second: QuestionReply,
}

impl AttemptReplies {
  /// Returns the replies `first` and `second`.
  #[must_use]
  pub const fn new(first: QuestionReply, second: QuestionReply) -> Self {
    Self { first, second }
  }

  /// Returns what the replies amount to.
  ///
  /// A failure of the second question counts only when the first one has been answered.
  #[must_use]
  pub const fn verdict(self) -> AttemptVerdict {
    match self.first {
      | QuestionReply::Pending => AttemptVerdict::Pending,
      | QuestionReply::Failed => AttemptVerdict::FirstFailed,
      | QuestionReply::NotAsked | QuestionReply::Answered => match self.second {
        | QuestionReply::Pending => AttemptVerdict::Pending,
        | QuestionReply::Failed => AttemptVerdict::SecondFailed,
        | QuestionReply::NotAsked | QuestionReply::Answered => AttemptVerdict::Answered,
      },
    }
  }
}
