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

use super::RouteeMailboxLoad;
use crate::routing::MailboxDepth;

const IDLE: RouteeMailboxLoad = RouteeMailboxLoad::Open { processing: false, depth: MailboxDepth::Empty };

#[test]
fn a_closed_mailbox_scores_as_the_empty_dead_letter_mailbox() {
  assert_eq!(RouteeMailboxLoad::Closed.score(), 0);
  assert_eq!(RouteeMailboxLoad::Closed.score(), IDLE.score());
}

#[test]
fn a_suspended_mailbox_scores_just_below_no_routee() {
  assert_eq!(RouteeMailboxLoad::Suspended.score(), i64::MAX - 1);
}

#[test]
fn processing_adds_one_to_the_depth() {
  let busy = RouteeMailboxLoad::Open { processing: true, depth: MailboxDepth::Empty };
  assert_eq!(busy.score(), 1);
  let busy_with_backlog = RouteeMailboxLoad::Open { processing: true, depth: MailboxDepth::Counted(2) };
  assert_eq!(busy_with_backlog.score(), 3);
  let busy_uncounted = RouteeMailboxLoad::Open { processing: true, depth: MailboxDepth::Uncounted };
  assert_eq!(busy_uncounted.score(), i64::MAX - 2);
}

#[test]
fn every_open_mailbox_scores_below_a_suspended_one() {
  let worst = RouteeMailboxLoad::Open { processing: true, depth: MailboxDepth::Counted(i64::MAX) };
  assert!(worst.score() < RouteeMailboxLoad::Suspended.score());
}
