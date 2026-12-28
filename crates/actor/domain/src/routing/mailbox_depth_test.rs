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

use super::MailboxDepth;

#[test]
fn an_empty_mailbox_adds_nothing() {
  assert_eq!(MailboxDepth::Empty.score(), 0);
}

#[test]
fn uncounted_messages_score_just_below_a_suspended_mailbox() {
  assert_eq!(MailboxDepth::Uncounted.score(), i64::MAX - 3);
}

#[test]
fn counted_messages_score_their_count() {
  assert_eq!(MailboxDepth::Counted(1).score(), 1);
  assert_eq!(MailboxDepth::Counted(5).score(), 5);
}

#[test]
fn a_count_of_zero_races_with_the_read_and_scores_as_uncounted() {
  assert_eq!(MailboxDepth::Counted(0).score(), MailboxDepth::Uncounted.score());
}

#[test]
fn a_count_beyond_the_uncounted_score_saturates_there() {
  assert_eq!(MailboxDepth::Counted(i64::MAX).score(), MailboxDepth::Uncounted.score());
}
