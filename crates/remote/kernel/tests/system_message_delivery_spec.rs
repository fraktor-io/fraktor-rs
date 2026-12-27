// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `remote/src/test/scala/org/apache/pekko/remote/artery/SystemMessageDeliverySpec.scala`
//! (Pekko v2.0.0) onto `SystemMessageDelivery` and `SystemMessageAcker` (#441).

use std::{collections::VecDeque, time::Duration};

use fraktor_remote_kernel::kernel::system_message::{
  acker::SystemMessageAcker,
  delivery::{DeliveryItem, QueuedControl, SendRefusal, SystemMessageDelivery, TakeOutcome},
  SystemMessageEnvelope, SystemMessageReply,
};
use fraktor_remote_kernel_domain::system_message::{DeliveryPhase, ReplyKind, SeqNo};
use fraktor_remote_testkit::FakeClock;

const ADDRESS_A_UID: u64 = 1;
const ADDRESS_B_UID: u64 = 2;
const MAX_BUFFER_SIZE: u64 = 1000;
const CONTROL_QUEUE_SIZE: usize = 20_000;
const GIVE_UP_TICKS: u32 = 10_000;

/// Sends `payload` and lets the stage take the next entry of the control queue.
fn send_and_take(delivery: &mut SystemMessageDelivery<String>, payload: String) -> Option<TakeOutcome<String>> {
  assert_eq!(delivery.send(payload), Ok(()));
  delivery.take_next()
}

struct DropFilter {
  drop_once: Vec<u64>,
}

impl DropFilter {
  fn new(drop_seq_numbers: &[u64]) -> Self {
    Self { drop_once: drop_seq_numbers.to_vec() }
  }

  fn should_drop(&mut self, seq: SeqNo) -> bool {
    if let Some(pos) = self.drop_once.iter().position(|&candidate| candidate == seq.raw()) {
      self.drop_once.remove(pos);
      true
    } else {
      false
    }
  }
}

struct XorShift64 {
  state: u64,
}

impl XorShift64 {
  const fn new(seed: u64) -> Self {
    Self { state: seed }
  }

  fn next_u64(&mut self) -> u64 {
    let mut x = self.state;
    x ^= x << 13;
    x ^= x >> 7;
    x ^= x << 17;
    self.state = x;
    x
  }

  fn should_drop_percent(&mut self, percent: u64) -> bool {
    (self.next_u64() % 100) < percent
  }
}

struct DeliveryHarness {
  delivery: SystemMessageDelivery<String>,
  acker: SystemMessageAcker,
  drop_filter: DropFilter,
  delivered: Vec<String>,
  reply_probe: VecDeque<SystemMessageReply>,
  last_reply: Option<SystemMessageReply>,
}

impl DeliveryHarness {
  fn new(drop_seq_numbers: &[u64]) -> Self {
    Self {
      delivery: SystemMessageDelivery::new(Some(ADDRESS_B_UID), MAX_BUFFER_SIZE, CONTROL_QUEUE_SIZE, GIVE_UP_TICKS),
      acker: SystemMessageAcker::new(),
      drop_filter: DropFilter::new(drop_seq_numbers),
      delivered: Vec::new(),
      reply_probe: VecDeque::new(),
      last_reply: None,
    }
  }

  fn offer_and_transmit(&mut self, payload: String) {
    assert_eq!(self.delivery.send(payload), Ok(()));
    self.take_queued();
  }

  /// Lets the stage take what it may from the control queue.
  fn take_queued(&mut self) {
    while let Some(outcome) = self.delivery.take_next() {
      match outcome {
        | TakeOutcome::Sent(env) => self.transmit_to_acker(env),
        | TakeOutcome::Buffered(_) => {},
        | other => panic!("unexpected outcome: {other:?}"),
      }
    }
  }

  fn transmit_to_acker(&mut self, env: SystemMessageEnvelope<String>) {
    if self.drop_filter.should_drop(env.seq_no()) {
      return;
    }
    let receipt = self.acker.receive(ADDRESS_A_UID, env.seq_no()).expect("sequence number must be non-zero");
    if receipt.delivered() {
      self.delivered.push(env.into_payload());
    }
    let reply = SystemMessageReply::new(receipt.reply_kind(), ADDRESS_B_UID, receipt.reply_seq());
    self.reply_probe.push_back(reply);
    self.last_reply = Some(reply);
  }

  fn expect_reply(&mut self, kind: ReplyKind, seq: u64) {
    let actual = self.reply_probe.pop_front().expect("expected control reply in probe");
    assert_eq!(actual, SystemMessageReply::new(kind, ADDRESS_B_UID, SeqNo::new(seq)));
  }

  fn deliver_last_reply(&mut self) {
    let reply = self.last_reply.take().expect("no reply available to deliver");
    self.deliver_reply(reply);
  }

  fn deliver_reply(&mut self, reply: SystemMessageReply) -> bool {
    if !self.delivery.defer_reply(reply) {
      return false;
    }
    self.delivery.apply_reply().expect("the admitted reply waits");
    if reply.kind() == ReplyKind::Nack {
      self.trigger_resend();
    }
    true
  }

  fn trigger_resend(&mut self) {
    if self.delivery.resend_tick() {
      self.drain_resends();
    }
  }

  fn drain_resends(&mut self) {
    while let Some(DeliveryItem::Sequenced(env)) = self.delivery.resend() {
      self.transmit_to_acker(env);
    }
  }
}

#[test]
fn be_delivered_with_real_actors() {
  let mut a_to_b = DeliveryHarness::new(&[]);
  let mut b_to_a =
    SystemMessageDelivery::<String>::new(Some(ADDRESS_A_UID), MAX_BUFFER_SIZE, CONTROL_QUEUE_SIZE, GIVE_UP_TICKS);
  let mut acker_a = SystemMessageAcker::new();

  a_to_b.offer_and_transmit("Watch(echo)".to_string());
  assert_eq!(a_to_b.delivered, vec!["Watch(echo)"]);
  a_to_b.expect_reply(ReplyKind::Ack, 1);
  a_to_b.deliver_last_reply();
  assert!(a_to_b.delivery.unacknowledged().is_empty());

  let Some(TakeOutcome::Sent(terminated_env)) = send_and_take(&mut b_to_a, "Terminated(echo)".to_string()) else {
    panic!("Terminated system message must be sent immediately");
  };
  let receipt = acker_a.receive(ADDRESS_B_UID, terminated_env.seq_no()).expect("Terminated seq must be valid");
  assert!(receipt.delivered());
  assert_eq!(terminated_env.payload(), "Terminated(echo)");
  assert_eq!(receipt.reply_kind(), ReplyKind::Ack);
  assert_eq!(receipt.reply_seq(), SeqNo::new(1));

  let reply = SystemMessageReply::new(receipt.reply_kind(), ADDRESS_A_UID, receipt.reply_seq());
  assert!(b_to_a.defer_reply(reply));
  assert!(b_to_a.apply_reply().is_some());
  assert!(b_to_a.upstream_finished());
  assert_eq!(b_to_a.phase(), DeliveryPhase::Stopped);
  assert!(a_to_b.delivery.upstream_finished());
  assert_eq!(a_to_b.delivery.phase(), DeliveryPhase::Stopped);
}

#[test]
fn be_delivered_when_concurrent_idle_stopping() {
  let mut harness = DeliveryHarness::new(&[]);
  let mut expected = Vec::new();

  for round in 1..=5 {
    assert!(harness.delivery.idle_transport());
    assert!(harness.delivery.is_idle());

    let watch_msg = format!("Watch({round})");
    let unwatch_msg = format!("Unwatch({round})");
    harness.offer_and_transmit(watch_msg.clone());
    harness.offer_and_transmit(unwatch_msg.clone());
    expected.push(watch_msg);
    expected.push(unwatch_msg);

    assert!(harness.delivery.resume_transport());
    assert!(!harness.delivery.is_idle());
    harness.drain_resends();
    harness.take_queued();
    harness.deliver_last_reply();
    assert!(harness.delivery.unacknowledged().is_empty());
  }

  harness.offer_and_transmit("Watch(final)".to_string());
  harness.offer_and_transmit("Terminated(echo2)".to_string());
  expected.push("Watch(final)".to_string());
  expected.push("Terminated(echo2)".to_string());
  harness.deliver_last_reply();

  assert_eq!(harness.delivered, expected);
  assert!(harness.delivery.upstream_finished());
  assert_eq!(harness.delivery.phase(), DeliveryPhase::Stopped);
  assert!(harness.delivery.dead_letters().is_empty());
}

#[test]
fn be_flushed_on_shutdown() {
  let mut harness = DeliveryHarness::new(&[2]);

  harness.offer_and_transmit("Watch(echo)".to_string());
  harness.offer_and_transmit("DeathWatchNotification(echo)".to_string());

  assert_eq!(harness.delivered, vec!["Watch(echo)"]);
  harness.expect_reply(ReplyKind::Ack, 1);
  harness.deliver_last_reply();

  assert!(harness.delivery.upstream_finished());
  assert_eq!(harness.delivery.phase(), DeliveryPhase::Draining);
  let rejected = "RejectedAfterShutdown".to_string();
  assert_eq!(harness.delivery.send(rejected.clone()), Err((SendRefusal::Ended, rejected)));

  harness.trigger_resend();
  assert_eq!(harness.delivered, vec!["Watch(echo)", "DeathWatchNotification(echo)"]);
  harness.expect_reply(ReplyKind::Ack, 2);
  harness.deliver_last_reply();

  assert_eq!(harness.delivery.phase(), DeliveryPhase::Stopped);
  assert!(!harness.delivery.quarantine_on_stop());
  assert!(harness.delivery.dead_letters().is_empty());
}

#[test]
fn be_resent_when_some_in_the_middle_are_lost() {
  let mut harness = DeliveryHarness::new(&[3, 4]);

  for n in 1..=5 {
    harness.offer_and_transmit(format!("msg-{n}"));
  }
  assert!(harness.delivery.upstream_finished());
  assert_eq!(harness.delivery.phase(), DeliveryPhase::Draining);

  assert_eq!(harness.delivered, vec!["msg-1", "msg-2"]);
  harness.expect_reply(ReplyKind::Ack, 1);
  harness.expect_reply(ReplyKind::Ack, 2);
  harness.expect_reply(ReplyKind::Nack, 2);
  assert!(harness.reply_probe.is_empty());

  harness.deliver_last_reply();

  assert_eq!(harness.delivered, vec!["msg-1", "msg-2", "msg-3", "msg-4", "msg-5"]);
  harness.expect_reply(ReplyKind::Ack, 3);
  harness.expect_reply(ReplyKind::Ack, 4);
  harness.expect_reply(ReplyKind::Ack, 5);
  assert!(harness.reply_probe.is_empty());

  harness.deliver_last_reply();
  assert_eq!(harness.delivery.phase(), DeliveryPhase::Stopped);
}

#[test]
fn be_resent_when_first_is_lost() {
  let mut harness = DeliveryHarness::new(&[1]);

  for n in 1..=3 {
    harness.offer_and_transmit(format!("msg-{n}"));
  }
  assert!(harness.delivery.upstream_finished());
  assert_eq!(harness.delivery.phase(), DeliveryPhase::Draining);

  assert!(harness.delivered.is_empty());
  harness.expect_reply(ReplyKind::Nack, 0);
  harness.expect_reply(ReplyKind::Nack, 0);
  assert!(harness.reply_probe.is_empty());

  harness.deliver_last_reply();

  assert_eq!(harness.delivered, vec!["msg-1", "msg-2", "msg-3"]);
  harness.expect_reply(ReplyKind::Ack, 1);
  harness.expect_reply(ReplyKind::Ack, 2);
  harness.expect_reply(ReplyKind::Ack, 3);
  assert!(harness.reply_probe.is_empty());

  harness.deliver_last_reply();
  assert_eq!(harness.delivery.phase(), DeliveryPhase::Stopped);
}

#[test]
fn be_resent_when_last_is_lost() {
  let mut harness = DeliveryHarness::new(&[3]);

  for n in 1..=3 {
    harness.offer_and_transmit(format!("msg-{n}"));
  }
  assert!(harness.delivery.upstream_finished());
  assert_eq!(harness.delivery.phase(), DeliveryPhase::Draining);

  assert_eq!(harness.delivered, vec!["msg-1", "msg-2"]);
  harness.expect_reply(ReplyKind::Ack, 1);
  harness.expect_reply(ReplyKind::Ack, 2);
  assert!(harness.deliver_reply(SystemMessageReply::new(ReplyKind::Ack, ADDRESS_B_UID, SeqNo::new(1))));
  assert!(harness.deliver_reply(SystemMessageReply::new(ReplyKind::Ack, ADDRESS_B_UID, SeqNo::new(2))));
  assert_eq!(harness.delivery.unacknowledged().len(), 1);

  harness.trigger_resend();
  assert_eq!(harness.delivered, vec!["msg-1", "msg-2", "msg-3"]);
  harness.expect_reply(ReplyKind::Ack, 3);

  harness.trigger_resend();
  assert_eq!(harness.delivered, vec!["msg-1", "msg-2", "msg-3"]);
  harness.expect_reply(ReplyKind::Ack, 3);

  harness.deliver_last_reply();
  assert_eq!(harness.delivery.phase(), DeliveryPhase::Stopped);
  assert!(!harness.delivery.resend_tick());
}

#[test]
fn be_ignored_when_ack_is_from_stale_remote_incarnation() {
  let mut harness = DeliveryHarness::new(&[3]);

  for n in 1..=3 {
    harness.offer_and_transmit(format!("msg-{n}"));
  }
  assert!(harness.delivery.upstream_finished());
  assert_eq!(harness.delivery.phase(), DeliveryPhase::Draining);

  assert_eq!(harness.delivered, vec!["msg-1", "msg-2"]);
  harness.expect_reply(ReplyKind::Ack, 1);
  harness.expect_reply(ReplyKind::Ack, 2);
  assert!(harness.deliver_reply(SystemMessageReply::new(ReplyKind::Ack, ADDRESS_B_UID, SeqNo::new(1))));
  assert!(harness.deliver_reply(SystemMessageReply::new(ReplyKind::Ack, ADDRESS_B_UID, SeqNo::new(2))));

  let stale_uid = ADDRESS_B_UID + 1000;
  let stale_ack = SystemMessageReply::new(ReplyKind::Ack, stale_uid, SeqNo::new(3));
  assert!(!harness.deliver_reply(stale_ack));
  assert_eq!(harness.delivery.unacknowledged().len(), 1);
  assert_eq!(harness.delivery.phase(), DeliveryPhase::Draining);

  harness.trigger_resend();
  assert_eq!(harness.delivered, vec!["msg-1", "msg-2", "msg-3"]);
  harness.expect_reply(ReplyKind::Ack, 3);

  harness.deliver_last_reply();
  assert_eq!(harness.delivery.phase(), DeliveryPhase::Stopped);
}

fn forward_with_random_drop(
  env: SystemMessageEnvelope<String>,
  acker: &mut SystemMessageAcker,
  rng: &mut XorShift64,
  delivered: &mut Vec<String>,
  wire_replies: &mut VecDeque<SystemMessageReply>,
) {
  if rng.should_drop_percent(5) {
    return;
  }
  let receipt = acker.receive(ADDRESS_A_UID, env.seq_no()).expect("seq valid");
  if receipt.delivered() {
    delivered.push(env.into_payload());
  }
  if !rng.should_drop_percent(5) {
    wire_replies.push_back(SystemMessageReply::new(receipt.reply_kind(), ADDRESS_B_UID, receipt.reply_seq()));
  }
}

fn drain_wire_replies(delivery: &mut SystemMessageDelivery<String>, wire_replies: &mut VecDeque<SystemMessageReply>) {
  while let Some(reply) = wire_replies.pop_front() {
    if delivery.defer_reply(reply) {
      delivery.apply_reply();
    }
  }
}

#[test]
fn deliver_all_during_stress_and_random_dropping() {
  const TOTAL: usize = 500;
  let mut delivery =
    SystemMessageDelivery::<String>::new(Some(ADDRESS_B_UID), MAX_BUFFER_SIZE, CONTROL_QUEUE_SIZE, GIVE_UP_TICKS);
  let mut acker = SystemMessageAcker::new();
  let mut rng = XorShift64::new(0x5EED_0441_CAFE_BABE);
  let mut delivered = Vec::with_capacity(TOTAL);
  let mut wire_replies = VecDeque::new();

  for n in 1..=TOTAL {
    if let Some(TakeOutcome::Sent(env)) = send_and_take(&mut delivery, format!("msg-{n}")) {
      forward_with_random_drop(env, &mut acker, &mut rng, &mut delivered, &mut wire_replies);
    }
  }
  assert!(delivery.upstream_finished());

  let mut rounds = 0usize;
  while delivery.phase() != DeliveryPhase::Stopped {
    rounds += 1;
    assert!(rounds < 10_000, "stress delivery must converge");
    drain_wire_replies(&mut delivery, &mut wire_replies);
    if delivery.phase() == DeliveryPhase::Stopped {
      break;
    }
    delivery.resend_tick();
    while let Some(DeliveryItem::Sequenced(env)) = delivery.resend() {
      forward_with_random_drop(env, &mut acker, &mut rng, &mut delivered, &mut wire_replies);
    }
  }

  let expected: Vec<String> = (1..=TOTAL).map(|n| format!("msg-{n}")).collect();
  assert_eq!(delivered, expected);
  assert!(delivery.unacknowledged().is_empty());
  assert!(delivery.dead_letters().is_empty());
}

#[test]
fn deliver_all_during_throttling_and_random_dropping() {
  const TOTAL: usize = 100;
  const BURST_LIMIT: usize = 10;
  const RESEND_INTERVAL_NANOS: u64 = 300_000_000;
  let clock = FakeClock::new(0);
  let mut next_resend_nanos = RESEND_INTERVAL_NANOS;
  let mut delivery =
    SystemMessageDelivery::<String>::new(Some(ADDRESS_B_UID), MAX_BUFFER_SIZE, CONTROL_QUEUE_SIZE, GIVE_UP_TICKS);
  let mut acker = SystemMessageAcker::new();
  let mut rng = XorShift64::new(0x0441_7420_771E_0001);
  let mut delivered = Vec::with_capacity(TOTAL);
  let mut wire_replies = VecDeque::new();
  for n in 1..=TOTAL {
    assert_eq!(delivery.send(format!("msg-{n}")), Ok(()));
  }

  let mut ticks = 0usize;
  while delivery.phase() != DeliveryPhase::Stopped {
    ticks += 1;
    assert!(ticks < 10_000, "throttled delivery must converge");

    for _ in 0..BURST_LIMIT {
      if let Some(TakeOutcome::Sent(env)) = delivery.take_next() {
        forward_with_random_drop(env, &mut acker, &mut rng, &mut delivered, &mut wire_replies);
      }
    }
    if delivery.phase() == DeliveryPhase::Open && delivery.control_queue().is_empty() {
      assert!(delivery.upstream_finished());
    }

    drain_wire_replies(&mut delivery, &mut wire_replies);
    if delivery.phase() == DeliveryPhase::Stopped {
      break;
    }

    clock.advance(Duration::from_millis(50));
    if clock.now_nanos() >= next_resend_nanos {
      next_resend_nanos = clock.now_nanos() + RESEND_INTERVAL_NANOS;
      delivery.resend_tick();
    }

    let mut resent_this_tick = 0usize;
    while resent_this_tick < BURST_LIMIT {
      let Some(DeliveryItem::Sequenced(env)) = delivery.resend() else {
        break;
      };
      resent_this_tick += 1;
      forward_with_random_drop(env, &mut acker, &mut rng, &mut delivered, &mut wire_replies);
    }
  }

  let expected: Vec<String> = (1..=TOTAL).map(|n| format!("msg-{n}")).collect();
  assert_eq!(delivered, expected);
  assert!(delivery.unacknowledged().is_empty());
  assert!(delivery.dead_letters().is_empty());
}

#[test]
fn not_be_delivered_when_concurrent_idle_stopping() {
  let mut harness = DeliveryHarness::new(&[]);
  assert!(harness.delivery.idle_transport());

  // The stage takes the message it had asked for before the transport stopped. The others wait.
  for round in 1..=5 {
    harness.offer_and_transmit(format!("Watch({round})"));
    harness.offer_and_transmit(format!("Unwatch({round})"));
    assert!(harness.delivery.resend().is_none());
  }
  assert!(harness.delivered.is_empty());
  assert!(harness.reply_probe.is_empty());
  assert_eq!((harness.delivery.unacknowledged().len(), harness.delivery.control_queue().len()), (1, 9));

  assert!(harness.delivery.stop());
  assert_eq!(harness.delivery.phase(), DeliveryPhase::Stopped);
  assert!(harness.delivery.quarantine_on_stop());
  assert_eq!(harness.delivery.dead_letters().len(), 10);
  for late in ["Watch(echo)", "Terminated(echo)"] {
    assert_eq!(harness.delivery.send(late.to_string()), Err((SendRefusal::Ended, late.to_string())));
  }

  assert!(harness.delivered.is_empty());
  assert!(harness.reply_probe.is_empty());
  assert!(harness.delivery.unacknowledged().is_empty());
}

/// Handles the notice that `request_clear` queued.
fn clear_after_notice(delivery: &mut SystemMessageDelivery<String>, uid: u64) {
  assert!(delivery.request_clear(uid));
  assert!(matches!(delivery.take_next(), Some(TakeOutcome::ClearHandled { .. })));
}

// `SystemMessageDelivery.scala:278-283` compares incarnation numbers, so the UIDs may have any order.
#[test]
fn a_clear_for_an_incarnation_the_stage_has_not_seen_keeps_the_messages() {
  for (first, second) in [(100, 500), (500, 100)] {
    let mut delivery = SystemMessageDelivery::new(Some(first), MAX_BUFFER_SIZE, CONTROL_QUEUE_SIZE, GIVE_UP_TICKS);
    assert!(matches!(send_and_take(&mut delivery, "m1".to_owned()), Some(TakeOutcome::Sent(_))));
    assert!(delivery.complete_handshake(second));
    clear_after_notice(&mut delivery, second);
    assert_eq!(delivery.dead_letters(), &[] as &[String], "UID {first} was followed by {second}");
  }
}

#[test]
fn a_clear_for_the_earlier_incarnation_applies_after_the_stage_moved_on() {
  for (first, second) in [(100, 500), (500, 100)] {
    let mut delivery = SystemMessageDelivery::new(Some(first), MAX_BUFFER_SIZE, CONTROL_QUEUE_SIZE, GIVE_UP_TICKS);
    assert!(delivery.complete_handshake(second));
    assert!(matches!(send_and_take(&mut delivery, "m1".to_owned()), Some(TakeOutcome::Sent(_))));
    assert!(matches!(send_and_take(&mut delivery, "m2".to_owned()), Some(TakeOutcome::Sent(_))));
    clear_after_notice(&mut delivery, first);
    assert_eq!(delivery.dead_letters(), &["m1", "m2"], "UID {first} was followed by {second}");
  }
}

/// `tryResend` takes the envelope from the queue before it clears the state, and still pushes it
/// (`SystemMessageDelivery.scala:215-236,302-309`).
#[test]
fn a_resend_that_notices_a_new_incarnation_sends_the_message_it_took() {
  let mut delivery =
    SystemMessageDelivery::new(Some(ADDRESS_B_UID), MAX_BUFFER_SIZE, CONTROL_QUEUE_SIZE, GIVE_UP_TICKS);
  assert!(matches!(send_and_take(&mut delivery, "m1".to_owned()), Some(TakeOutcome::Sent(_))));
  assert!(matches!(send_and_take(&mut delivery, "m2".to_owned()), Some(TakeOutcome::Sent(_))));
  assert!(delivery.resend_tick());
  assert!(delivery.complete_handshake(ADDRESS_B_UID + 1));

  let Some(DeliveryItem::Sequenced(resent)) = delivery.resend() else { panic!("the message taken from the queue") };
  assert_eq!((resent.seq_no(), resent.payload().as_str()), (SeqNo::new(1), "m1"));
  assert_eq!(delivery.dead_letters(), &["m1", "m2"]);
  assert!(delivery.unacknowledged().is_empty());
  assert!(delivery.resend().is_none(), "the rest of the queue is gone");

  let Some(TakeOutcome::Sent(next)) = send_and_take(&mut delivery, "m3".to_owned()) else {
    panic!("the new incarnation accepts messages");
  };
  assert_eq!(next.seq_no(), SeqNo::new(1), "numbering starts over");
}

/// Every entry goes through one queue (`Association.scala:588,449-452`), so a notice is handled before the
/// messages that were sent after it.
#[test]
fn a_clear_notice_is_handled_before_the_messages_sent_after_it() {
  let mut delivery =
    SystemMessageDelivery::new(Some(ADDRESS_B_UID), MAX_BUFFER_SIZE, CONTROL_QUEUE_SIZE, GIVE_UP_TICKS);
  assert!(matches!(send_and_take(&mut delivery, "m1".to_owned()), Some(TakeOutcome::Sent(_))));
  assert!(delivery.complete_handshake(ADDRESS_B_UID + 1));
  assert_eq!(delivery.send("m2".to_owned()), Ok(()));
  assert!(delivery.request_clear(ADDRESS_B_UID));
  assert_eq!(delivery.send("m3".to_owned()), Ok(()));

  let mut sent = Vec::new();
  while let Some(outcome) = delivery.take_next() {
    match outcome {
      | TakeOutcome::Sent(env) => sent.push((env.payload().clone(), env.seq_no().raw())),
      | TakeOutcome::ClearHandled { cleared } => assert!(cleared),
      | other => panic!("unexpected outcome: {other:?}"),
    }
  }
  assert_eq!(sent, [("m2".to_owned(), 1), ("m3".to_owned(), 1)], "the notice cleared `m2`, and not `m3`");
  assert_eq!(delivery.dead_letters(), ["m1", "m2"]);
}

/// A full control queue quarantines the peer, and the notice is lost with it (`Association.scala:393-396,449-452`).
#[test]
fn a_full_control_queue_quarantines_the_peer() {
  let mut delivery = SystemMessageDelivery::new(Some(ADDRESS_B_UID), MAX_BUFFER_SIZE, 1, GIVE_UP_TICKS);
  assert_eq!(delivery.send("m1".to_owned()), Ok(()));
  assert_eq!(delivery.send("m2".to_owned()), Err((SendRefusal::QueueFull, "m2".to_owned())));
  assert!(delivery.peer_quarantined());
  assert_eq!(delivery.control_queue(), &[QueuedControl::System("m1".to_owned())]);
  assert!(matches!(delivery.take_next(), Some(TakeOutcome::Sent(_))));
  assert_eq!(delivery.send("m3".to_owned()), Err((SendRefusal::Quarantined, "m3".to_owned())));
}

/// The unacknowledged messages (`SystemMessageDelivery.scala:247-273`) and the control queue
/// (`Association.scala:393-396`) each have their own limit, and each quarantines the peer by itself.
#[test]
fn the_buffer_and_the_control_queue_are_limited_separately() {
  let mut buffer_full = SystemMessageDelivery::new(Some(ADDRESS_B_UID), 3, 1, GIVE_UP_TICKS);
  for n in 1..=3 {
    assert!(matches!(send_and_take(&mut buffer_full, format!("m{n}")), Some(TakeOutcome::Sent(_))));
  }
  assert!(!buffer_full.peer_quarantined(), "three messages wait for an Ack, and a queue of one was never full");
  assert_eq!(send_and_take(&mut buffer_full, "m4".to_owned()), Some(TakeOutcome::OverflowQuarantined));
  assert!(buffer_full.peer_quarantined());
  assert_eq!(buffer_full.unacknowledged().len(), 3);
  assert_eq!(buffer_full.dead_letters(), ["m4"]);

  let mut queue_full = SystemMessageDelivery::new(Some(ADDRESS_B_UID), 1, 3, GIVE_UP_TICKS);
  for n in 1..=3 {
    assert_eq!(queue_full.send(format!("m{n}")), Ok(()));
  }
  assert!(!queue_full.peer_quarantined(), "three messages wait in the queue, and a buffer of one is still empty");
  assert_eq!(queue_full.send("m4".to_owned()), Err((SendRefusal::QueueFull, "m4".to_owned())));
  assert!(queue_full.peer_quarantined());
  assert!(queue_full.unacknowledged().is_empty());
  assert_eq!(queue_full.control_queue().len(), 3);
}

/// The callbacks of a Pekko stage have no limit, so no reply is dropped however many wait.
#[test]
fn every_reply_of_the_peer_is_queued() {
  let mut delivery =
    SystemMessageDelivery::new(Some(ADDRESS_B_UID), MAX_BUFFER_SIZE, CONTROL_QUEUE_SIZE, GIVE_UP_TICKS);
  for n in 1..=1000 {
    assert!(matches!(send_and_take(&mut delivery, format!("m{n}")), Some(TakeOutcome::Sent(_))));
  }
  for seq in 1..=1000 {
    assert!(delivery.defer_reply(SystemMessageReply::new(ReplyKind::Ack, ADDRESS_B_UID, SeqNo::new(seq))));
  }
  while delivery.apply_reply().is_some() {}
  assert!(delivery.unacknowledged().is_empty());
}

/// Pekko applies a reply in one callback (`SystemMessageDelivery.scala:179-213`), so a tick or the end of
/// the upstream comes before or after it and is handled.
#[test]
fn signals_between_two_replies_are_handled() {
  let mut delivery =
    SystemMessageDelivery::new(Some(ADDRESS_B_UID), MAX_BUFFER_SIZE, CONTROL_QUEUE_SIZE, GIVE_UP_TICKS);
  for n in 1..=2 {
    assert!(matches!(send_and_take(&mut delivery, format!("m{n}")), Some(TakeOutcome::Sent(_))));
  }
  for seq in 1..=2 {
    assert!(delivery.defer_reply(SystemMessageReply::new(ReplyKind::Ack, ADDRESS_B_UID, SeqNo::new(seq))));
  }

  assert!(delivery.apply_reply().is_some());
  assert!(delivery.resend_tick());
  assert_eq!(delivery.retry_head(), Some(SeqNo::new(2)));
  assert!(delivery.upstream_finished());
  assert_eq!(delivery.phase(), DeliveryPhase::Draining);
  assert!(delivery.apply_reply().is_some());
  assert_eq!(delivery.phase(), DeliveryPhase::Stopped);
}

/// Without a UID there is nobody to quarantine (`Association.scala:549-552,607-620`), so a full queue refuses
/// only the message at hand. The messages before it are sent after the handshake.
#[test]
fn a_full_control_queue_before_the_handshake_refuses_only_one_message() {
  let mut delivery = SystemMessageDelivery::new(None, MAX_BUFFER_SIZE, 1, GIVE_UP_TICKS);
  assert_eq!(delivery.send("m1".to_owned()), Ok(()));
  assert_eq!(delivery.send("m2".to_owned()), Err((SendRefusal::QueueFull, "m2".to_owned())));
  assert!(!delivery.peer_quarantined());
  assert_eq!(delivery.take_next(), None, "the handshake holds the messages back");

  assert!(delivery.complete_handshake(ADDRESS_B_UID));
  assert_eq!(delivery.incarnation(), 1, "the first UID belongs to the first incarnation");
  let Some(TakeOutcome::Sent(env)) = delivery.take_next() else { panic!("the first message is sent") };
  assert_eq!((env.payload().as_str(), env.seq_no()), ("m1", SeqNo::FIRST));
  assert_eq!(delivery.send("m3".to_owned()), Ok(()));
  assert_eq!(delivery.send("m4".to_owned()), Err((SendRefusal::QueueFull, "m4".to_owned())));
  assert!(delivery.peer_quarantined(), "the UID is known now");
}

#[test]
fn a_quarantine_before_the_handshake_is_ignored() {
  let mut delivery = SystemMessageDelivery::new(None, MAX_BUFFER_SIZE, CONTROL_QUEUE_SIZE, GIVE_UP_TICKS);
  assert!(!delivery.request_clear(ADDRESS_B_UID));
  assert!(delivery.control_queue().is_empty());
  assert!(delivery.complete_handshake(ADDRESS_B_UID));
  assert_eq!(delivery.send("m1".to_owned()), Ok(()));
}

/// Pekko sends each payload to the dead letters once (`SystemMessageDelivery.scala:268-273,311-315`).
#[test]
fn dead_letters_are_handed_over_once_and_not_kept_over_a_restart() {
  let mut delivery =
    SystemMessageDelivery::new(Some(ADDRESS_B_UID), MAX_BUFFER_SIZE, CONTROL_QUEUE_SIZE, GIVE_UP_TICKS);
  for round in 1..=3 {
    let (sent, queued) = (format!("sent {round}"), format!("queued {round}"));
    assert!(matches!(send_and_take(&mut delivery, sent.clone()), Some(TakeOutcome::Sent(_))));
    assert_eq!(delivery.send(queued.clone()), Ok(()));
    assert!(delivery.stop());
    assert_eq!(delivery.take_dead_letters(), [sent, queued], "only what this stage left");
    assert!(delivery.dead_letters().is_empty());
    assert!(delivery.restart());
  }
}
