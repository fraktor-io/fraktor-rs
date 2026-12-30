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

//! What follows each end of a question.

use super::QuestionStep;
use crate::dns::request_ids::QuestionOutcome;

#[test]
fn only_an_answer_releases_the_id() {
  assert_eq!(QuestionStep::after(QuestionOutcome::Answered), QuestionStep::ReleaseAndAnswer);
  assert_eq!(QuestionStep::after(QuestionOutcome::DuplicateId), QuestionStep::AskAgain);
  assert_eq!(QuestionStep::after(QuestionOutcome::Failed), QuestionStep::FailAndDrop);
  assert_eq!(QuestionStep::after(QuestionOutcome::Unexpected), QuestionStep::FailAndDrop);
}
