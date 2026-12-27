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

//! Replay of `specs/interface/remote_system_message_contract.qnt` on `SystemMessageDelivery` and `SystemMessageAcker`
//! (#441).

extern crate fraktor_remote_testkit;

mod support {
  mod quint_replay;

  pub(super) use quint_replay::{drive, is_cache_mode, replay_cached, Picks, Replayed};
}

use std::collections::BTreeSet;

use fraktor_remote_kernel::kernel::system_message::{
  acker::SystemMessageAcker,
  delivery::{
    AdmittedReply, DeliveryDecision, DeliveryItem, QueuedControl, SendRefusal, SystemMessageDelivery, TakeOutcome,
  },
  SystemMessageReply,
};
use fraktor_remote_kernel_domain::system_message::{DeliveryPhase, ReplyKind, SeqNo};
use quint_connect::runner::{run_test, Config, RunConfig};
use serde_json::{json, Value};
use support::{drive, is_cache_mode, replay_cached, Picks, Replayed};

fn unit(tag: &str) -> Value {
  json!({ "tag": tag, "value": null })
}

fn set_value(items: impl IntoIterator<Item = u64>) -> Value {
  json!(items.into_iter().collect::<BTreeSet<_>>())
}

fn reply_kind_json(kind: ReplyKind) -> Value {
  match kind {
    | ReplyKind::Ack => unit("Ack"),
    | ReplyKind::Nack => unit("Nack"),
  }
}

fn admitted_reply_json(admitted: AdmittedReply) -> Value {
  let r = admitted.reply();
  json!({
    "peerAtReceipt": admitted.peer_at_receipt(),
    "reply": { "kind": reply_kind_json(r.kind()), "seq": r.seq_no().raw(), "uid": r.uid() },
  })
}

fn queued_json(entry: &QueuedControl<u64>) -> Value {
  match entry {
    | QueuedControl::System(_) => unit("System"),
    | QueuedControl::Clear(incarnation) => json!({ "tag": "Clear", "value": incarnation }),
  }
}

fn picked_reply(picks: &Picks<'_>) -> SystemMessageReply {
  let kind = match picks.get::<Value>("kind")["tag"].as_str() {
    | Some("Ack") => ReplyKind::Ack,
    | Some("Nack") => ReplyKind::Nack,
    | other => panic!("unexpected reply kind {other:?}"),
  };
  SystemMessageReply::new(kind, picks.get("uid"), SeqNo::new(picks.get("seq")))
}

struct Harness {
  delivery: SystemMessageDelivery<u64>,
  acker: SystemMessageAcker,
  wire: BTreeSet<u64>,
  next_payload: u64,
}

impl Harness {
  /// As in the model, the UID 0 stands for a peer before the handshake.
  fn new(peer: u64) -> Self {
    Self {
      delivery: SystemMessageDelivery::new((peer != 0).then_some(peer), 2, 2, 2),
      acker: SystemMessageAcker::new(),
      wire: BTreeSet::new(),
      next_payload: 1,
    }
  }

  /// The state of `initForAckThree`: message 1 is acknowledged, 2 and 3 are not, and the reply to 3
  /// waits.
  fn with_ack_three() -> Self {
    let mut harness = Self::new(1);
    harness.send_and_take(2);
    harness.receive(1, 1);
    harness.accept_reply();
    harness.apply_reply();
    harness.send_and_take(1);
    harness.receive(1, 2);
    harness.receive(1, 3);
    harness.accept_reply();
    harness
  }

  /// The state of `initForRetry`: a resend is running, and the reply to message 1 waits.
  fn with_retry() -> Self {
    let mut harness = Self::new(1);
    harness.send_and_take(2);
    harness.resend_tick();
    harness.receive(1, 1);
    harness.accept_reply();
    harness
  }

  /// The state of `initPastDeadline`: message 1 waited for a reply until the deadline, and message 2 is queued.
  fn past_deadline() -> Self {
    let mut harness = Self::new(1);
    harness.send_and_take(1);
    for _ in 0..2 {
      assert!(harness.delivery.wait_without_ack());
    }
    harness.send();
    harness
  }

  fn send_and_take(&mut self, count: usize) {
    for _ in 0..count {
      self.send();
      self.take_next();
    }
  }

  /// A refused message comes back to the caller with the reason.
  fn send(&mut self) {
    let payload = self.next_payload;
    self.next_payload += 1;
    let quarantined = self.delivery.peer_quarantined();
    let queued = self.delivery.control_queue().len();
    let expected = match (quarantined, queued) {
      | (true, _) => Err((SendRefusal::Quarantined, payload)),
      | (false, 2..) => Err((SendRefusal::QueueFull, payload)),
      | (false, _) => Ok(()),
    };
    assert_eq!(self.delivery.send(payload), expected);
  }

  fn take_next(&mut self) {
    match self.delivery.take_next() {
      | Some(TakeOutcome::Sent(env)) => {
        self.wire.insert(env.seq_no().raw());
      },
      | Some(TakeOutcome::Expired) => self.wire.clear(),
      | Some(TakeOutcome::Buffered(_) | TakeOutcome::OverflowQuarantined | TakeOutcome::ClearHandled { .. }) | None => {
      },
    }
  }

  fn request_clear(&mut self, uid: u64) {
    let before = self.delivery.control_queue().len();
    let queued = self.delivery.request_clear(uid);
    assert_eq!(self.delivery.control_queue().len(), before + usize::from(queued));
  }

  fn peer(&self) -> u64 {
    self.delivery.peer().unwrap_or(0)
  }

  fn apply_reply(&mut self) {
    assert!(self.delivery.apply_reply().is_some());
  }

  fn accept_reply(&mut self) {
    let receipt = self.acker.last_receipt().expect("receipt exists");
    assert_eq!(receipt.origin_uid(), 1);
    let reply = SystemMessageReply::new(receipt.reply_kind(), self.peer(), receipt.reply_seq());
    assert!(self.delivery.defer_reply(reply));
  }

  fn resend_tick(&mut self) {
    assert!(self.delivery.resend_tick());
    if self.delivery.decision() == DeliveryDecision::Expired {
      self.wire.clear();
    }
  }

  fn resend(&mut self) {
    if let Some(DeliveryItem::Sequenced(env)) = self.delivery.resend() {
      self.wire.insert(env.seq_no().raw());
    }
  }

  fn stop(&mut self) {
    assert!(self.delivery.stop());
    self.wire.clear();
  }

  fn receive(&mut self, from: u64, seq: u64) {
    assert!(self.acker.receive(from, SeqNo::new(seq)).is_some());
  }
}

impl Replayed for Harness {
  fn apply(&mut self, action: &str, picks: &Picks<'_>) {
    match action {
      | "init" => *self = Self::new(picks.get("firstUid")),
      | "initForAckThree" => *self = Self::with_ack_three(),
      | "initForRetry" => *self = Self::with_retry(),
      | "initPastDeadline" => *self = Self::past_deadline(),
      | "send" | "sendToQuarantined" | "fullQueueKeepsPeer" | "quarantineUnknown" => self.send(),
      | "takeMessage" | "takeClear" | "pullInput" | "forgetInFlight" | "overflow" | "skipOfferDeadline"
      | "clearByUid" | "clearJumps" | "takeInResend" => self.take_next(),
      | "loseCopy" => assert!(self.wire.remove(&picks.get("seq")), "the wire holds the copy"),
      | "receive" => self.receive(picks.get("uid"), picks.get("seq")),
      | "duplicate" | "sharedSequence" => self.receive(2, 1),
      | "acceptReply" => self.accept_reply(),
      | "limitReplies" => {
        let reply = SystemMessageReply::new(ReplyKind::Ack, self.peer(), SeqNo::FIRST);
        assert!(self.delivery.defer_reply(reply));
      },
      | "untrustedReply" => {
        let reply = picked_reply(picks);
        assert_eq!(self.delivery.defer_reply(reply), reply.uid() == self.peer());
      },
      | "staleReply" => {
        let reply = SystemMessageReply::new(ReplyKind::Ack, 3 - self.peer(), SeqNo::FIRST);
        assert!(!self.delivery.defer_reply(reply));
      },
      | "applyReply" | "futureReply" | "skipAckThree" | "resendOnNack" => self.apply_reply(),
      | "resendTick" | "skipRetryDeadline" | "loseTick" => self.resend_tick(),
      | "resend" | "dropTaken" => self.resend(),
      | "idleTransport" => {
        assert!(self.delivery.idle_transport());
        self.wire.clear();
      },
      | "resumeTransport" => assert!(self.delivery.resume_transport()),
      | "upstreamFinished" | "keepQueue" => assert!(self.delivery.upstream_finished()),
      | "waitWithoutAck" => assert!(self.delivery.wait_without_ack()),
      | "stopStage" | "keepOnStop" => self.stop(),
      | "takeDeadLetters" | "keepDeadLetters" => {
        let waiting = self.delivery.dead_letters().to_vec();
        assert_eq!(self.delivery.take_dead_letters(), waiting);
      },
      | "restart" | "restartForgetsQuarantine" => assert!(self.delivery.restart()),
      | "requestClear" => self.request_clear(picks.get("uid")),
      | "forgetRepeatedClear" => self.request_clear(3 - self.peer()),
      | "completeHandshake" => assert!(self.delivery.complete_handshake(picks.get("uid"))),
      | "newIncarnation" | "forgetQuarantine" => {
        assert!(self.delivery.complete_handshake(3 - self.peer()));
        self.acker.reset();
        self.wire.clear();
      },
      | other => panic!("unexpected Quint action: {other}"),
    }
  }

  fn observe(&self) -> Value {
    let phase = match self.delivery.phase() {
      | DeliveryPhase::Open => unit("Open"),
      | DeliveryPhase::Draining => unit("Draining"),
      | DeliveryPhase::Stopped => unit("Stopped"),
    };
    let decision = match self.delivery.decision() {
      | DeliveryDecision::None => unit("NoDecision"),
      | DeliveryDecision::AppliedReply { before, highest, seq } => json!({
        "tag": "AppliedReply",
        "value": { "before": before.raw(), "highest": highest.raw(), "seq": seq.raw() }
      }),
      | DeliveryDecision::Expired => unit("Expired"),
    };
    let reception = match self.acker.last_receipt() {
      | None => unit("NoReception"),
      | Some(r) => json!({
        "tag": "Received",
        "value": {
          "before": r.before().raw(),
          "delivered": r.delivered(),
          "from": r.origin_uid(),
          "kind": reply_kind_json(r.reply_kind()),
          "reply": r.reply_seq().raw(),
          "seq": r.seq_no().raw(),
        }
      }),
    };
    let pending = self.delivery.unacknowledged().iter().map(|env| env.seq_no().raw());
    let waiting: Vec<Value> = self.delivery.waiting_replies().iter().copied().map(admitted_reply_json).collect();
    json!({
      "delivery": {
        "ackAge": self.delivery.ack_age(),
        "acked": self.delivery.window().acked().raw(),
        "deadLetters": self.delivery.dead_letters().len(),
        "decision": decision,
        "demand": self.delivery.has_demand(),
        "firstSender": self.acker.last_received(1).raw(),
        "highest": self.delivery.window().highest().raw(),
        "idle": self.delivery.is_idle(),
        "incarnation": self.delivery.incarnation(),
        "otherSender": self.acker.last_received(2).raw(),
        "peer": self.peer(),
        "peerQuarantined": self.delivery.peer_quarantined(),
        "pending": set_value(pending),
        "phase": phase,
        "queue": self.delivery.control_queue().iter().map(queued_json).collect::<Vec<_>>(),
        "quarantineOnStop": self.delivery.quarantine_on_stop(),
        "reception": reception,
        "retryHead": self.delivery.retry_head().map_or(0, SeqNo::raw),
        "waitingReplies": waiting,
      },
      "wire": set_value(self.wire.iter().copied()),
    })
  }
}

fn config(init: &str, step: &str, samples: usize) -> Config<RunConfig> {
  Config {
    test_name: format!("remote_system_message {init} {step}"),
    gen_config: RunConfig {
      spec: "specs/interface/remote_system_message_contract.qnt".into(),
      main: None,
      init: Some(init.to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(samples),
      max_steps: Some(25),
      seed: "0x444".to_owned(),
    },
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_system_message_matches_quint_spec() {
  let expected = [
    "acceptReply",
    "applyReply",
    "completeHandshake",
    "idleTransport",
    "init",
    "initForAckThree",
    "initForRetry",
    "loseCopy",
    "newIncarnation",
    "pullInput",
    "receive",
    "requestClear",
    "resend",
    "resendTick",
    "restart",
    "resumeTransport",
    "send",
    "stopStage",
    "takeClear",
    "takeDeadLetters",
    "takeMessage",
    "untrustedReply",
    "upstreamFinished",
    "waitWithoutAck",
  ];
  let mut followed = BTreeSet::new();
  for init in ["init", "initForAckThree", "initForRetry"] {
    let (driver, log) = drive(init, Harness::new(1));
    let entry_id = format!("remote_system_message_contract/{init}");
    let outcome =
      if is_cache_mode() { replay_cached(driver, &entry_id) } else { run_test(driver, config(init, "step", 400)) };
    followed.extend(log.assert_followed(outcome));
  }
  assert_eq!(followed, expected.map(str::to_owned).into());
}

/// Every walk below also takes one broken action. The replay must stop there, and only on what the
/// broken rule governs.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn remote_system_message_rejects_each_mutant() {
  let cleared = [
    "delivery.acked",
    "delivery.ackAge",
    "delivery.deadLetters",
    "delivery.decision",
    "delivery.highest",
    "delivery.incarnation",
    "delivery.pending",
    "delivery.retryHead",
  ];
  let ended = [
    &cleared[..],
    &["delivery.phase", "delivery.quarantineOnStop", "wire"],
    &["delivery.demand", "delivery.queue", "delivery.waitingReplies"],
  ]
  .concat();
  let replied = ["delivery.acked", "delivery.pending", "delivery.phase", "delivery.retryHead"];
  let received = ["delivery.firstSender", "delivery.otherSender", "delivery.reception"];
  let taken = [&ended[..], &["delivery.peerQuarantined"]].concat();
  for (init, step, action, governed) in [
    ("init", "mutantForgetInFlightStep", "forgetInFlight", ["delivery.pending"].as_slice()),
    ("init", "mutantOverflowStep", "overflow", &taken),
    ("init", "mutantDuplicateStep", "duplicate", &received),
    ("init", "mutantSharedSequenceStep", "sharedSequence", &received),
    ("init", "mutantStaleReplyStep", "staleReply", &["delivery.waitingReplies"]),
    ("initForAckThree", "mutantFutureReplyStep", "futureReply", &ended),
    ("initForAckThree", "mutantSkipAckThreeStep", "skipAckThree", &replied),
    ("init", "mutantResendOnNackStep", "resendOnNack", &["delivery.retryHead"]),
    ("init", "mutantLoseTickStep", "loseTick", &["delivery.retryHead"]),
    ("init", "mutantFullQueueKeepsPeerStep", "fullQueueKeepsPeer", &["delivery.peerQuarantined"]),
    ("init", "mutantQuarantineUnknownStep", "quarantineUnknown", &["delivery.peerQuarantined"]),
    ("initForRetry", "mutantForgetQuarantineStep", "forgetQuarantine", &["delivery.peerQuarantined"]),
    ("initForRetry", "mutantDropTakenStep", "dropTaken", &["wire"]),
    ("init", "mutantKeepOnStopStep", "keepOnStop", &ended),
    ("initPastDeadline", "mutantSkipOfferDeadlineStep", "skipOfferDeadline", &ended),
    ("initPastDeadline", "mutantSkipRetryDeadlineStep", "skipRetryDeadline", &ended),
    ("init", "mutantClearByUidStep", "clearByUid", &cleared),
    ("init", "mutantClearJumpsStep", "clearJumps", &taken),
    (
      "init",
      "mutantKeepQueueStep",
      "keepQueue",
      &["delivery.deadLetters", "delivery.quarantineOnStop", "delivery.queue"],
    ),
    ("init", "mutantKeepDeadLettersStep", "keepDeadLetters", &["delivery.deadLetters"]),
    ("init", "mutantForgetRepeatedClearStep", "forgetRepeatedClear", &["delivery.queue"]),
    ("initForRetry", "mutantTakeInResendStep", "takeInResend", &taken),
    ("init", "mutantSendToQuarantinedStep", "sendToQuarantined", &["delivery.queue"]),
    ("init", "mutantRestartForgetsQuarantineStep", "restartForgetsQuarantine", &["delivery.peerQuarantined"]),
    ("init", "mutantLimitRepliesStep", "limitReplies", &["delivery.waitingReplies"]),
  ] {
    let (driver, log) = drive(step, Harness::new(1));
    let entry_id = format!("remote_system_message_contract/{init}_{step}");
    let outcome =
      if is_cache_mode() { replay_cached(driver, &entry_id) } else { run_test(driver, config(init, step, 1000)) };
    log.assert_rejected(outcome, &[action], governed);
  }
}

/// Sends `payload` to an empty control queue and takes it at once.
fn offer(delivery: &mut SystemMessageDelivery<u64>, payload: u64) -> Option<TakeOutcome<u64>> {
  assert_eq!(delivery.send(payload), Ok(()));
  delivery.take_next()
}

#[test]
fn stopped_stage_does_not_reopen_on_new_incarnation() {
  let mut delivery = SystemMessageDelivery::new(Some(1), 2, 2, 2);
  assert!(matches!(offer(&mut delivery, 10), Some(TakeOutcome::Sent(_))));
  assert!(delivery.stop());
  assert!(delivery.quarantine_on_stop());
  assert!(delivery.complete_handshake(2));
  assert_eq!(delivery.phase(), DeliveryPhase::Stopped);
  assert_eq!(delivery.send(20), Err((SendRefusal::Ended, 20)));
}

/// The association keeps its state when a new control stream replaces the stopped one
/// (`Association.scala:965-1000`).
#[test]
fn a_restarted_stage_still_knows_the_quarantined_peer() {
  let mut delivery = SystemMessageDelivery::new(Some(1), 2, 2, 2);
  assert!(!delivery.restart(), "the stage still runs");
  assert!(matches!(offer(&mut delivery, 10), Some(TakeOutcome::Sent(_))));
  assert!(delivery.stop());
  assert!(!delivery.request_clear(1), "no stream is left to clear");
  assert!(delivery.restart());
  assert_eq!(delivery.send(20), Err((SendRefusal::Quarantined, 20)));

  assert!(delivery.complete_handshake(2));
  let Some(TakeOutcome::Sent(env)) = offer(&mut delivery, 30) else { panic!("the new peer gets messages") };
  assert_eq!(env.seq_no(), SeqNo::FIRST);
}

#[test]
fn a_quarantined_uid_that_comes_back_is_still_quarantined() {
  let mut delivery = SystemMessageDelivery::<u64>::new(Some(100), 2, 2, 2);
  assert!(delivery.request_clear(100));
  assert!(delivery.complete_handshake(500));
  assert!(!delivery.peer_quarantined());
  assert!(delivery.complete_handshake(100));
  assert!(delivery.peer_quarantined());
  assert!(!delivery.request_clear(100), "the UID is quarantined already");
}

/// `Association.scala:595-606` sends the notice every time, also for a UID it does not know.
#[test]
fn a_notice_for_another_uid_is_queued_every_time() {
  let mut delivery = SystemMessageDelivery::new(Some(100), 2, 2, 2);
  for payload in [10, 20] {
    assert!(matches!(offer(&mut delivery, payload), Some(TakeOutcome::Sent(_))));
  }
  assert!(delivery.complete_handshake(500));
  assert!(delivery.request_clear(100));
  assert!(delivery.request_clear(499));
  assert_eq!(delivery.control_queue(), &[QueuedControl::Clear(1), QueuedControl::Clear(1)]);
  assert_eq!(delivery.take_next(), Some(TakeOutcome::ClearHandled { cleared: true }));
  assert_eq!(delivery.dead_letters(), &[10, 20]);
  assert_eq!(delivery.take_next(), Some(TakeOutcome::ClearHandled { cleared: true }));
  assert!(delivery.window().is_empty());
  assert_eq!(delivery.incarnation(), 2);
}
