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

use super::{CallbackAction, HandshakeAcceptance, HandshakeKind, HandshakePhase, InputDisposition};

#[test]
fn first_pull_completes_known_peers_and_waits_for_unknown_ones() {
  assert_eq!(HandshakePhase::Start.on_first_pull(true), Some(HandshakePhase::Completed));
  assert_eq!(HandshakePhase::Start.on_first_pull(false), Some(HandshakePhase::Waiting));
  assert_eq!(HandshakePhase::Waiting.on_first_pull(false), None);
  assert_eq!(HandshakePhase::Waiting.on_peer_known(), HandshakePhase::Completed);
  assert_eq!(HandshakePhase::Start.on_peer_known(), HandshakePhase::Start);
}

#[test]
fn timers_follow_the_phase() {
  assert!(HandshakePhase::Start.deadline_armed() && !HandshakePhase::Start.retry_armed());
  assert!(HandshakePhase::Waiting.deadline_armed() && HandshakePhase::Waiting.retry_armed());
  for phase in [HandshakePhase::Completed, HandshakePhase::TimedOut, HandshakePhase::Stopped] {
    assert!(!phase.deadline_armed() && !phase.retry_armed());
  }
  assert_eq!(HandshakePhase::Waiting.on_deadline(), Some(HandshakePhase::TimedOut));
  assert_eq!(HandshakePhase::Completed.on_deadline(), None);
  assert_eq!(HandshakePhase::Completed.on_stop(), Some(HandshakePhase::Stopped));
  assert_eq!(HandshakePhase::TimedOut.on_stop(), None);
}

#[test]
fn callback_timers_preserve_the_order_of_deadline_and_pull() {
  let start = HandshakePhase::Start;
  assert!(start.callback_deadline(false, false));
  assert!(start.callback_deadline(true, true));
  assert!(!start.callback_deadline(true, false));
  assert!(!HandshakePhase::Completed.callback_deadline(false, false));
  assert_eq!(start.callback_action(true, true), CallbackAction::TimeOut);
  assert_eq!(start.callback_action(true, false), CallbackAction::FirstPull);
  assert_eq!(HandshakePhase::Completed.callback_action(true, false), CallbackAction::Continue);
}

#[test]
fn probed_input_waits_until_demand_returns() {
  let completed = HandshakePhase::Completed;
  assert_eq!(completed.input_disposition(false, false, true, false), Some(InputDisposition::Retain));
  assert_eq!(completed.input_disposition(false, true, false, false), Some(InputDisposition::Deliver));
  assert_eq!(completed.input_disposition(false, true, false, true), Some(InputDisposition::Retain));
  assert_eq!(completed.input_disposition(true, true, true, false), None);
  assert_eq!(completed.input_disposition(false, false, false, false), None);
  assert_eq!(HandshakePhase::Waiting.input_disposition(false, true, true, false), None);
}

#[test]
fn inbound_admission() {
  assert!(HandshakeAcceptance::completes(HandshakeKind::Request, false, true, true));
  assert!(!HandshakeAcceptance::completes(HandshakeKind::Request, true, false, true));
  assert!(HandshakeAcceptance::completes(HandshakeKind::Response, true, false, true));
  assert!(!HandshakeAcceptance::completes(HandshakeKind::Response, false, true, true));
  assert!(!HandshakeAcceptance::completes(HandshakeKind::Response, true, true, false));
  assert!(HandshakeAcceptance::delivers(21, Some(21), false));
  assert!(!HandshakeAcceptance::delivers(21, Some(21), true));
  assert!(!HandshakeAcceptance::delivers(21, None, false));
  assert!(HandshakeAcceptance::delivers(0, Some(0), false));
  assert!(HandshakeAcceptance::renews(None, true, 0));
  assert!(!HandshakeAcceptance::renews(None, false, 7));
  assert!(HandshakeAcceptance::renews(Some(0), false, 7));
  assert!(!HandshakeAcceptance::renews(Some(7), false, 7));
  assert!(!HandshakeAcceptance::registers(true));
}
