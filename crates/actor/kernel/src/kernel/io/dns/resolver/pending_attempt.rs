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

//! The questions of one attempt and their answers.

use alloc::vec::Vec;
use core::error::Error;

use fraktor_actor_domain::dns::resolution::{AttemptReplies, AttemptVerdict, QuestionReply};

use crate::kernel::io::dns::client::Answer;
use crate::kernel::sync::Arc;

type QuestionResult = Result<Answer, Arc<dyn Error + Send + Sync>>;

/// A question of an attempt.
pub(super) enum AttemptQuestion {
  /// The request type leaves this question out.
  NotAsked,
  /// The question with this request id waits.
  Waiting(u64),
  /// The question has its result.
  Done(QuestionResult),
}

impl AttemptQuestion {
  const fn reply(&self) -> QuestionReply {
    match self {
      | Self::NotAsked => QuestionReply::NotAsked,
      | Self::Waiting(_) => QuestionReply::Pending,
      | Self::Done(Ok(_)) => QuestionReply::Answered,
      | Self::Done(Err(_)) => QuestionReply::Failed,
    }
  }
}

/// The one or two questions about one name to one DNS client.
///
/// Mirrors the promises of `pendingQuestions` and the future that `resolvedFut` makes of them. The first
/// question decides alone when it fails, and the second one counts only after the first one has its answer.
pub(super) struct PendingAttempt {
  first: AttemptQuestion,
  second: AttemptQuestion,
}

impl PendingAttempt {
  pub(super) const fn new(first: AttemptQuestion, second: AttemptQuestion) -> Self {
    Self { first, second }
  }

  /// Notes the result of the question with `request_id`. Another request id belongs to an attempt that is
  /// over.
  pub(super) fn complete(&mut self, request_id: u64, result: &QuestionResult) {
    for question in [&mut self.first, &mut self.second] {
      if matches!(question, AttemptQuestion::Waiting(waiting) if *waiting == request_id) {
        *question = AttemptQuestion::Done(result.clone());
      }
    }
  }

  /// Returns the answers in the order of the questions, or the failure that decided, once there is one of
  /// the two.
  pub(super) fn outcome(&self) -> Option<Result<Vec<&Answer>, Arc<dyn Error + Send + Sync>>> {
    let failed = match AttemptReplies::new(self.first.reply(), self.second.reply()).verdict() {
      | AttemptVerdict::Pending => return None,
      | AttemptVerdict::Answered => {
        let answers = [&self.first, &self.second].into_iter().filter_map(|question| match question {
          | AttemptQuestion::Done(Ok(answer)) => Some(answer),
          | _ => None,
        });
        return Some(Ok(answers.collect()));
      },
      | AttemptVerdict::FirstFailed => &self.first,
      | AttemptVerdict::SecondFailed => &self.second,
    };
    match failed {
      | AttemptQuestion::Done(Err(cause)) => Some(Err(Arc::clone(cause))),
      | _ => None,
    }
  }
}
