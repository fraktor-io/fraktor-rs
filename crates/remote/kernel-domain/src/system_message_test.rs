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

use super::{DeliveryPhase, DeliveryWindow, ReceiptDecision, ReplyKind, SeqNo};

#[test]
fn seq_no_is_strictly_monotonic_and_saturates_distance() {
  assert_eq!(SeqNo::ZERO.raw(), 0);
  assert_eq!(SeqNo::FIRST.raw(), 1);
  assert_eq!(SeqNo::ZERO.next(), Some(SeqNo::FIRST));
  assert_eq!(SeqNo::new(u64::MAX).next(), None);
  assert!(SeqNo::FIRST.is_after(SeqNo::ZERO));
  assert!(!SeqNo::ZERO.is_after(SeqNo::ZERO));
  assert!(SeqNo::ZERO.is_at_most(SeqNo::FIRST));
  assert_eq!(SeqNo::new(5).distance_from(SeqNo::new(2)), 3);
  assert_eq!(SeqNo::new(2).distance_from(SeqNo::new(5)), 0);
}

#[test]
fn delivery_phase_transitions_follow_upstream_and_drain_rules() {
  assert!(DeliveryPhase::Open.is_running() && DeliveryPhase::Open.accepts_offers());
  assert!(DeliveryPhase::Draining.is_running() && !DeliveryPhase::Draining.accepts_offers());
  assert!(DeliveryPhase::Stopped.is_stopped() && !DeliveryPhase::Stopped.is_running());

  assert_eq!(DeliveryPhase::Open.on_upstream_finished(false), Some(DeliveryPhase::Stopped));
  assert_eq!(DeliveryPhase::Open.on_upstream_finished(true), Some(DeliveryPhase::Draining));
  assert_eq!(DeliveryPhase::Draining.on_upstream_finished(false), None);
  assert_eq!(DeliveryPhase::Stopped.on_upstream_finished(false), None);

  assert_eq!(DeliveryPhase::Draining.on_reply_drained(true, true), DeliveryPhase::Stopped);
  assert_eq!(DeliveryPhase::Draining.on_reply_drained(false, true), DeliveryPhase::Draining);
  assert_eq!(DeliveryPhase::Draining.on_reply_drained(true, false), DeliveryPhase::Draining);
  assert_eq!(DeliveryPhase::Open.on_reply_drained(true, true), DeliveryPhase::Open);
}

#[test]
fn receipt_decision_handles_in_order_duplicate_and_gap() {
  let first = ReceiptDecision::evaluate(SeqNo::ZERO, SeqNo::FIRST).expect("in-order first");
  assert!(first.delivered());
  assert_eq!(first.reply_kind(), ReplyKind::Ack);
  assert_eq!(first.reply_seq(), SeqNo::FIRST);
  assert_eq!(first.next_last_received(), SeqNo::FIRST);

  let dup = ReceiptDecision::evaluate(SeqNo::new(2), SeqNo::FIRST).expect("duplicate");
  assert!(!dup.delivered());
  assert_eq!(dup.reply_kind(), ReplyKind::Ack);
  assert_eq!(dup.reply_seq(), SeqNo::new(2));
  assert_eq!(dup.next_last_received(), SeqNo::new(2));

  let gap = ReceiptDecision::evaluate(SeqNo::ZERO, SeqNo::new(2)).expect("gap");
  assert!(!gap.delivered());
  assert_eq!(gap.reply_kind(), ReplyKind::Nack);
  assert_eq!(gap.reply_seq(), SeqNo::ZERO);
  assert_eq!(gap.next_last_received(), SeqNo::ZERO);

  assert_eq!(ReceiptDecision::evaluate(SeqNo::new(u64::MAX), SeqNo::FIRST), None);
}

#[test]
fn delivery_window_enforces_capacity_and_cumulative_prefix_release() {
  let w0 = DeliveryWindow::new(2);
  assert!(w0.is_empty());
  assert!(!w0.is_full());
  assert_eq!(w0.capacity(), 2);

  let (w1, s1) = w0.try_allocate().expect("slot 1");
  assert_eq!(s1, SeqNo::FIRST);
  assert_eq!(w1.unacknowledged_count(), 1);

  let (w2, s2) = w1.try_allocate().expect("slot 2");
  assert_eq!(s2, SeqNo::new(2));
  assert!(w2.is_full());
  assert_eq!(w2.try_allocate(), None);

  let (w2_future, advanced_future) = w2.apply_reply(SeqNo::new(3));
  assert!(!advanced_future);
  assert_eq!(w2_future, w2);

  let (w2_stale, advanced_stale) = w2.apply_reply(SeqNo::ZERO);
  assert!(!advanced_stale);
  assert_eq!(w2_stale, w2);

  let (w3, advanced_two) = w2.apply_reply(SeqNo::new(2));
  assert!(advanced_two);
  assert!(w3.is_empty());
  assert_eq!(w3.acked(), SeqNo::new(2));
  assert_eq!(w3.highest(), SeqNo::new(2));

  let (w4, s3) = w3.try_allocate().expect("slot 3 after cumulative ack");
  assert_eq!(s3, SeqNo::new(3));
  let (cleared, discarded) = w4.clear();
  assert_eq!(discarded, 1);
  assert_eq!(cleared, DeliveryWindow::new(2));

  assert!(DeliveryWindow::should_clear_for_incarnation(2, 1));
  assert!(DeliveryWindow::should_clear_for_incarnation(2, 2));
  assert!(!DeliveryWindow::should_clear_for_incarnation(1, 2));
  assert!(DeliveryWindow::is_reply_uid_valid(42, 42));
  assert!(!DeliveryWindow::is_reply_uid_valid(42, 43));
}
