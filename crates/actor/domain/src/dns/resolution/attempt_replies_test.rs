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

//! What the replies of an attempt amount to.

use super::AttemptReplies;
use crate::dns::resolution::AttemptVerdict;
use crate::dns::resolution::QuestionReply::{Answered, Failed, NotAsked, Pending};

#[test]
fn both_questions_have_to_be_answered() {
  for first in [NotAsked, Answered] {
    for second in [NotAsked, Answered] {
      assert_eq!(AttemptReplies::new(first, second).verdict(), AttemptVerdict::Answered);
    }
    assert_eq!(AttemptReplies::new(first, Pending).verdict(), AttemptVerdict::Pending);
  }
}

#[test]
fn a_failure_of_the_first_question_does_not_wait_for_the_second() {
  for second in [NotAsked, Pending, Answered, Failed] {
    assert_eq!(AttemptReplies::new(Failed, second).verdict(), AttemptVerdict::FirstFailed);
  }
}

#[test]
fn a_failure_of_the_second_question_waits_for_the_first() {
  assert_eq!(AttemptReplies::new(Pending, Failed).verdict(), AttemptVerdict::Pending);
  assert_eq!(AttemptReplies::new(Answered, Failed).verdict(), AttemptVerdict::SecondFailed);
  assert_eq!(AttemptReplies::new(NotAsked, Failed).verdict(), AttemptVerdict::SecondFailed);
}
