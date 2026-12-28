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

use crate::pattern::{AskCompletionAction, AskLifecycle, AskOutcomeKind, AskPipeDelivery};

#[test]
fn pipe_then_expire_then_reply_settles_once_as_timed_out() {
  let mut lifecycle = AskLifecycle::new();
  assert!(!lifecycle.is_completed());
  assert!(lifecycle.can_expire());
  assert_eq!(lifecycle.pipe(), AskPipeDelivery::Queue);

  assert_eq!(lifecycle.expire(), AskCompletionAction::FlushTimeout);
  assert!(lifecycle.is_completed());
  assert!(!lifecycle.can_expire());
  assert_eq!(lifecycle.outcome, AskOutcomeKind::TimedOut);
  assert_eq!(lifecycle.pipe(), AskPipeDelivery::DeliverTimeout);

  assert_eq!(lifecycle.reply(), AskCompletionAction::Ignored);
  assert_eq!(lifecycle.outcome, AskOutcomeKind::TimedOut);
}

#[test]
fn reply_then_expire_ignores_expiry_and_pipes_reply() {
  let mut lifecycle = AskLifecycle::new();
  assert_eq!(lifecycle.reply(), AskCompletionAction::FlushReply);
  assert_eq!(lifecycle.expire(), AskCompletionAction::Ignored);
  assert_eq!(lifecycle.outcome, AskOutcomeKind::Replied);
  assert_eq!(lifecycle.pipe(), AskPipeDelivery::DeliverReply);
}

#[test]
fn terminate_system_blocks_expire_but_allows_later_reply() {
  let mut lifecycle = AskLifecycle::new();
  assert!(lifecycle.terminate_system());
  assert!(lifecycle.system_terminated);
  assert!(!lifecycle.can_expire());
  assert_eq!(lifecycle.expire(), AskCompletionAction::Ignored);
  assert_eq!(lifecycle.outcome, AskOutcomeKind::Pending);

  assert_eq!(lifecycle.reply(), AskCompletionAction::FlushReply);
  assert_eq!(lifecycle.outcome, AskOutcomeKind::Replied);
  assert_eq!(lifecycle.pipe(), AskPipeDelivery::DeliverReply);
}

#[test]
fn failure_reply_after_termination_flushes_and_stays_settled() {
  let mut lifecycle = AskLifecycle::new();
  assert_eq!(lifecycle.pipe(), AskPipeDelivery::Queue);
  assert!(lifecycle.terminate_system());
  assert_eq!(lifecycle.fail_reply(), AskCompletionAction::FlushFailure);
  assert!(lifecycle.is_completed());
  assert_eq!(lifecycle.outcome, AskOutcomeKind::Failed);
  assert_eq!(lifecycle.pipe(), AskPipeDelivery::DeliverFailure);
  assert_eq!(lifecycle.reply(), AskCompletionAction::Ignored);
  assert_eq!(lifecycle.fail_reply(), AskCompletionAction::Ignored);
  assert_eq!(lifecycle.expire(), AskCompletionAction::Ignored);
}

#[test]
fn terminate_after_settlement_returns_false_and_preserves_outcome() {
  let mut lifecycle = AskLifecycle::settled(AskOutcomeKind::TimedOut);
  assert!(!lifecycle.terminate_system());
  assert!(lifecycle.system_terminated);
  assert_eq!(lifecycle.outcome, AskOutcomeKind::TimedOut);
  assert_eq!(lifecycle.reply(), AskCompletionAction::Ignored);
}
