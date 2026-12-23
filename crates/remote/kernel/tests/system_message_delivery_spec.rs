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
  delivery::{OfferOutcome, SystemMessageDelivery},
  SystemMessageEnvelope, SystemMessageReply,
};
use fraktor_remote_kernel_domain::system_message::{DeliveryPhase, ReplyKind, SeqNo};
use fraktor_remote_testkit::FakeClock;

const ADDRESS_A_UID: u64 = 1;
const ADDRESS_B_UID: u64 = 2;
const MAX_BUFFER_SIZE: u64 = 1000;
const REPLY_CAPACITY: usize = 64;
const GIVE_UP_TICKS: u32 = 10_000;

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
      delivery: SystemMessageDelivery::new(ADDRESS_B_UID, MAX_BUFFER_SIZE, REPLY_CAPACITY, GIVE_UP_TICKS),
      acker: SystemMessageAcker::new(),
      drop_filter: DropFilter::new(drop_seq_numbers),
      delivered: Vec::new(),
      reply_probe: VecDeque::new(),
      last_reply: None,
    }
  }

  fn offer_and_transmit(&mut self, payload: String) {
    match self.delivery.offer(payload) {
      | OfferOutcome::Sent(env) => self.transmit_to_acker(env),
      | OfferOutcome::Buffered(_) => {},
      | other => panic!("unexpected offer outcome: {other:?}"),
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
    let admitted = self.delivery.begin_reply().expect("admitted reply must begin");
    assert_eq!(admitted.reply(), reply);
    self.delivery.complete_reply().expect("active reply must complete");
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
    while let Some(env) = self.delivery.resend() {
      self.transmit_to_acker(env);
    }
  }
}

#[test]
fn be_delivered_with_real_actors() {
  let mut a_to_b = DeliveryHarness::new(&[]);
  let mut b_to_a = SystemMessageDelivery::<String>::new(ADDRESS_A_UID, MAX_BUFFER_SIZE, REPLY_CAPACITY, GIVE_UP_TICKS);
  let mut acker_a = SystemMessageAcker::new();

  a_to_b.offer_and_transmit("Watch(echo)".to_string());
  assert_eq!(a_to_b.delivered, vec!["Watch(echo)"]);
  a_to_b.expect_reply(ReplyKind::Ack, 1);
  a_to_b.deliver_last_reply();
  assert!(a_to_b.delivery.unacknowledged().is_empty());

  let OfferOutcome::Sent(terminated_env) = b_to_a.offer("Terminated(echo)".to_string()) else {
    panic!("Terminated system message must be sent immediately");
  };
  let receipt = acker_a.receive(ADDRESS_B_UID, terminated_env.seq_no()).expect("Terminated seq must be valid");
  assert!(receipt.delivered());
  assert_eq!(terminated_env.payload(), "Terminated(echo)");
  assert_eq!(receipt.reply_kind(), ReplyKind::Ack);
  assert_eq!(receipt.reply_seq(), SeqNo::new(1));

  let reply = SystemMessageReply::new(receipt.reply_kind(), ADDRESS_A_UID, receipt.reply_seq());
  assert!(b_to_a.defer_reply(reply));
  assert!(b_to_a.begin_reply().is_some());
  assert!(b_to_a.complete_reply().is_some());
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
  assert_eq!(harness.delivery.offer("RejectedAfterShutdown".to_string()), OfferOutcome::Rejected);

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
      delivery.begin_reply();
      delivery.complete_reply();
    }
  }
}

#[test]
fn deliver_all_during_stress_and_random_dropping() {
  const TOTAL: usize = 500;
  let mut delivery =
    SystemMessageDelivery::<String>::new(ADDRESS_B_UID, MAX_BUFFER_SIZE, REPLY_CAPACITY, GIVE_UP_TICKS);
  let mut acker = SystemMessageAcker::new();
  let mut rng = XorShift64::new(0x5EED_0441_CAFE_BABE);
  let mut delivered = Vec::with_capacity(TOTAL);
  let mut wire_replies = VecDeque::new();

  for n in 1..=TOTAL {
    if let OfferOutcome::Sent(env) = delivery.offer(format!("msg-{n}")) {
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
    while let Some(env) = delivery.resend() {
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
    SystemMessageDelivery::<String>::new(ADDRESS_B_UID, MAX_BUFFER_SIZE, REPLY_CAPACITY, GIVE_UP_TICKS);
  let mut acker = SystemMessageAcker::new();
  let mut rng = XorShift64::new(0x0441_7420_771E_0001);
  let mut delivered = Vec::with_capacity(TOTAL);
  let mut wire_replies = VecDeque::new();
  let mut next_offer = 1usize;

  let mut ticks = 0usize;
  while delivery.phase() != DeliveryPhase::Stopped {
    ticks += 1;
    assert!(ticks < 10_000, "throttled delivery must converge");

    let mut sent_this_tick = 0usize;
    while next_offer <= TOTAL && sent_this_tick < BURST_LIMIT {
      let payload = format!("msg-{next_offer}");
      next_offer += 1;
      if let OfferOutcome::Sent(env) = delivery.offer(payload) {
        sent_this_tick += 1;
        forward_with_random_drop(env, &mut acker, &mut rng, &mut delivered, &mut wire_replies);
      }
      if next_offer > TOTAL {
        assert!(delivery.upstream_finished());
      }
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
      let Some(env) = delivery.resend() else {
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

  for round in 1..=5 {
    let watch_seq = SeqNo::new((round * 2 - 1) as u64);
    let unwatch_seq = SeqNo::new((round * 2) as u64);
    assert_eq!(harness.delivery.offer(format!("Watch({round})")), OfferOutcome::Buffered(watch_seq));
    assert_eq!(harness.delivery.offer(format!("Unwatch({round})")), OfferOutcome::Buffered(unwatch_seq));
    assert!(harness.delivery.resend().is_none());
  }

  assert!(harness.delivered.is_empty());
  assert!(harness.reply_probe.is_empty());
  assert_eq!(harness.delivery.unacknowledged().len(), 10);

  assert!(harness.delivery.stop());
  assert_eq!(harness.delivery.phase(), DeliveryPhase::Stopped);
  assert!(harness.delivery.quarantine_on_stop());
  assert_eq!(harness.delivery.dead_letters().len(), 10);
  assert_eq!(harness.delivery.offer("Watch(echo)".to_string()), OfferOutcome::Rejected);
  assert_eq!(harness.delivery.offer("Terminated(echo)".to_string()), OfferOutcome::Rejected);

  assert!(harness.delivered.is_empty());
  assert!(harness.reply_probe.is_empty());
  assert!(harness.delivery.unacknowledged().is_empty());
}

/// Handles the notice that `request_clear` queued.
fn clear_after_notice(delivery: &mut SystemMessageDelivery<String>, uid: u64) {
  assert!(delivery.request_clear(uid));
  let notice = *delivery.clear_notices().first().expect("a queued notice");
  assert!(delivery.clear_delivery(notice));
}

// `SystemMessageDelivery.scala:278-283` compares incarnation numbers, so the UIDs may have any order.
#[test]
fn a_clear_for_an_incarnation_the_stage_has_not_seen_keeps_the_messages() {
  for (first, second) in [(100, 500), (500, 100)] {
    let mut delivery = SystemMessageDelivery::new(first, MAX_BUFFER_SIZE, REPLY_CAPACITY, GIVE_UP_TICKS);
    assert!(matches!(delivery.offer("m1".to_owned()), OfferOutcome::Sent(_)));
    assert!(delivery.new_incarnation(second));
    clear_after_notice(&mut delivery, second);
    assert_eq!(delivery.dead_letters(), &[] as &[String], "UID {first} was followed by {second}");
  }
}

#[test]
fn a_clear_for_the_earlier_incarnation_applies_after_the_stage_moved_on() {
  for (first, second) in [(100, 500), (500, 100)] {
    let mut delivery = SystemMessageDelivery::new(first, MAX_BUFFER_SIZE, REPLY_CAPACITY, GIVE_UP_TICKS);
    assert!(delivery.new_incarnation(second));
    assert!(matches!(delivery.offer("m1".to_owned()), OfferOutcome::Sent(_)));
    assert!(matches!(delivery.offer("m2".to_owned()), OfferOutcome::Sent(_)));
    clear_after_notice(&mut delivery, first);
    assert_eq!(delivery.dead_letters(), &["m1", "m2"], "UID {first} was followed by {second}");
  }
}

/// `tryResend` takes the envelope from the queue before it clears the state, and still pushes it
/// (`SystemMessageDelivery.scala:215-236,302-309`).
#[test]
fn a_resend_that_notices_a_new_incarnation_sends_the_message_it_took() {
  let mut delivery = SystemMessageDelivery::new(ADDRESS_B_UID, MAX_BUFFER_SIZE, REPLY_CAPACITY, GIVE_UP_TICKS);
  assert!(matches!(delivery.offer("m1".to_owned()), OfferOutcome::Sent(_)));
  assert!(matches!(delivery.offer("m2".to_owned()), OfferOutcome::Sent(_)));
  assert!(delivery.resend_tick());
  assert!(delivery.new_incarnation(ADDRESS_B_UID + 1));

  let resent = delivery.resend().expect("the message taken from the queue");
  assert_eq!((resent.seq_no(), resent.payload().as_str()), (SeqNo::new(1), "m1"));
  assert_eq!(delivery.dead_letters(), &["m1", "m2"]);
  assert!(delivery.unacknowledged().is_empty());
  assert!(delivery.resend().is_none(), "the rest of the queue is gone");

  let OfferOutcome::Sent(next) = delivery.offer("m3".to_owned()) else {
    panic!("the new incarnation accepts messages");
  };
  assert_eq!(next.seq_no(), SeqNo::new(1), "numbering starts over");
}
