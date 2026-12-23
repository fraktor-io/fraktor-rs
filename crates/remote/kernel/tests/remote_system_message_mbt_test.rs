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

//! Replay of `specs/remote_system_message.qnt` on `SystemMessageDelivery` and `SystemMessageAcker`
//! (#441).

mod support {
  mod quint_replay;

  pub(super) use quint_replay::{drive, Picks, Replayed};
}

use std::collections::BTreeSet;

use fraktor_remote_kernel::kernel::system_message::{
  acker::SystemMessageAcker,
  delivery::{AdmittedReply, DeliveryCallback, DeliveryDecision, OfferOutcome, SystemMessageDelivery},
  SystemMessageReply,
};
use fraktor_remote_kernel_domain::system_message::{DeliveryPhase, ReplyKind, SeqNo};
use quint_connect::runner::{run_test, Config, RunConfig};
use serde_json::{json, Value};
use support::{drive, Picks, Replayed};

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
  fn new(peer: u64) -> Self {
    Self {
      delivery: SystemMessageDelivery::new(peer, 2, 2, 2),
      acker: SystemMessageAcker::new(),
      wire: BTreeSet::new(),
      next_payload: 1,
    }
  }

  fn offer(&mut self) {
    let payload = self.next_payload;
    self.next_payload += 1;
    match self.delivery.offer(payload) {
      | OfferOutcome::Sent(env) => {
        self.wire.insert(env.seq_no().raw());
      },
      | OfferOutcome::Expired => self.wire.clear(),
      | OfferOutcome::Buffered(_) | OfferOutcome::OverflowQuarantined | OfferOutcome::Rejected => {},
    }
  }

  fn resend_tick(&mut self) {
    assert!(self.delivery.resend_tick());
    if self.delivery.decision() == DeliveryDecision::Expired {
      self.wire.clear();
    }
  }

  fn resend(&mut self) {
    if let Some(env) = self.delivery.resend() {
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
      | "offer" | "forgetInFlight" | "overflow" | "skipOfferDeadline" => self.offer(),
      | "loseCopy" => assert!(self.wire.remove(&picks.get("seq")), "the wire holds the copy"),
      | "receive" => self.receive(picks.get("uid"), picks.get("seq")),
      | "duplicate" | "sharedSequence" => self.receive(2, 1),
      | "acceptReply" => {
        let receipt = self.acker.last_receipt().expect("receipt exists");
        assert_eq!(receipt.origin_uid(), 1);
        let reply = SystemMessageReply::new(receipt.reply_kind(), self.delivery.peer(), receipt.reply_seq());
        assert!(self.delivery.defer_reply(reply));
      },
      | "untrustedReply" => {
        let reply = picked_reply(picks);
        assert_eq!(self.delivery.defer_reply(reply), reply.uid() == self.delivery.peer());
      },
      | "staleReply" => {
        let reply = SystemMessageReply::new(ReplyKind::Ack, 3 - self.delivery.peer(), SeqNo::FIRST);
        assert!(!self.delivery.defer_reply(reply));
      },
      | "beginReply" => assert!(self.delivery.begin_reply().is_some()),
      | "completeReply" | "futureReply" | "skipAckThree" => assert!(self.delivery.complete_reply().is_some()),
      | "resendTick" | "skipRetryDeadline" => self.resend_tick(),
      | "resend" | "resendInAck" | "dropTaken" | "reentrantResend" => self.resend(),
      | "idleTransport" => {
        assert!(self.delivery.idle_transport());
        self.wire.clear();
      },
      | "resumeTransport" => assert!(self.delivery.resume_transport()),
      | "upstreamFinished" => assert!(self.delivery.upstream_finished()),
      | "waitWithoutAck" => assert!(self.delivery.wait_without_ack()),
      | "stopStage" | "keepOnStop" => self.stop(),
      | "requestClear" => assert!(self.delivery.request_clear(picks.get("uid"))),
      | "clearDelivery" => assert!(self.delivery.clear_delivery(picks.get("incarnation"))),
      | "clearByUid" => assert!(self.delivery.clear_delivery(picks.get("notice"))),
      | "newIncarnation" | "forgetQuarantine" => {
        assert!(self.delivery.new_incarnation(3 - self.delivery.peer()));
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
    let callback = match self.delivery.callback() {
      | DeliveryCallback::None => unit("NoCallback"),
      | DeliveryCallback::Applying { admitted, retry_head } => json!({
        "tag": "Applying",
        "value": { "admitted": admitted_reply_json(admitted), "retryHead": retry_head.map_or(0, SeqNo::raw) }
      }),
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
        "callback": callback,
        "clearNotices": set_value(self.delivery.clear_notices().iter().copied().map(u64::from)),
        "deadLetters": self.delivery.dead_letters().len(),
        "decision": decision,
        "firstSender": self.acker.last_received(1).raw(),
        "highest": self.delivery.window().highest().raw(),
        "idle": self.delivery.is_idle(),
        "incarnation": self.delivery.incarnation(),
        "otherSender": self.acker.last_received(2).raw(),
        "peer": self.delivery.peer(),
        "peerQuarantined": self.delivery.peer_quarantined(),
        "pending": set_value(pending),
        "phase": phase,
        "quarantineOnStop": self.delivery.quarantine_on_stop(),
        "reception": reception,
        "retryHead": self.delivery.retry_head().map_or(0, SeqNo::raw),
        "waitingReplies": waiting,
      },
      "wire": set_value(self.wire.iter().copied()),
    })
  }
}

fn config(step: &str, samples: usize) -> Config<RunConfig> {
  Config {
    test_name: format!("remote_system_message {step}"),
    gen_config: RunConfig {
      spec: "specs/remote_system_message.qnt".into(),
      main: None,
      init: Some("init".to_owned()),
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
    "beginReply",
    "clearDelivery",
    "completeReply",
    "idleTransport",
    "init",
    "loseCopy",
    "newIncarnation",
    "offer",
    "receive",
    "reentrantResend",
    "requestClear",
    "resend",
    "resendTick",
    "resumeTransport",
    "stopStage",
    "untrustedReply",
    "upstreamFinished",
    "waitWithoutAck",
  ];
  let (driver, log) = drive("step", Harness::new(1));
  assert_eq!(log.assert_followed(run_test(driver, config("step", 400))), expected.map(str::to_owned).into());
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
    &["delivery.callback", "delivery.clearNotices", "delivery.waitingReplies"],
  ]
  .concat();
  let replied = ["delivery.acked", "delivery.pending", "delivery.phase", "delivery.retryHead"];
  let received = ["delivery.firstSender", "delivery.otherSender", "delivery.reception"];
  for (step, action, governed) in [
    ("mutantForgetInFlightStep", "forgetInFlight", ["delivery.pending"].as_slice()),
    ("mutantOverflowStep", "overflow", &[&ended[..], &["delivery.peerQuarantined"]].concat()),
    ("mutantDuplicateStep", "duplicate", &received),
    ("mutantSharedSequenceStep", "sharedSequence", &received),
    ("mutantStaleReplyStep", "staleReply", &["delivery.waitingReplies"]),
    ("mutantFutureReplyStep", "futureReply", &ended),
    ("mutantSkipAckThreeStep", "skipAckThree", &replied),
    ("mutantResendInAckStep", "resendInAck", &[&cleared[..], &["wire"]].concat()),
    ("mutantForgetQuarantineStep", "forgetQuarantine", &["delivery.peerQuarantined"]),
    ("mutantDropTakenStep", "dropTaken", &["wire"]),
    ("mutantKeepOnStopStep", "keepOnStop", &ended),
    ("mutantSkipOfferDeadlineStep", "skipOfferDeadline", &ended),
    ("mutantSkipRetryDeadlineStep", "skipRetryDeadline", &ended),
    ("mutantClearByUidStep", "clearByUid", &cleared),
  ] {
    let (driver, log) = drive(step, Harness::new(1));
    log.assert_rejected(run_test(driver, config(step, 4000)), &[action], governed);
  }
}

#[test]
fn stopped_stage_does_not_reopen_on_new_incarnation() {
  let mut delivery = SystemMessageDelivery::new(1, 2, 2, 2);
  assert!(matches!(delivery.offer(10_u64), OfferOutcome::Sent(_)));
  assert!(delivery.stop());
  assert!(delivery.quarantine_on_stop());
  assert!(!delivery.new_incarnation(2));
  assert_eq!(delivery.phase(), DeliveryPhase::Stopped);
}

#[test]
fn a_quarantined_uid_that_comes_back_is_still_quarantined() {
  let mut delivery = SystemMessageDelivery::<u64>::new(100, 2, 2, 2);
  assert!(delivery.request_clear(100));
  assert!(delivery.new_incarnation(500));
  assert!(!delivery.peer_quarantined());
  assert!(delivery.new_incarnation(100));
  assert!(delivery.peer_quarantined());
  assert!(!delivery.request_clear(100), "the UID is quarantined already");
}

#[test]
fn request_clear_accepts_non_adjacent_prior_peer_uid() {
  let mut delivery = SystemMessageDelivery::new(100, 2, 2, 2);
  assert!(matches!(delivery.offer(10_u64), OfferOutcome::Sent(_)));
  assert!(matches!(delivery.offer(20_u64), OfferOutcome::Sent(_)));
  assert!(delivery.new_incarnation(500));
  assert!(delivery.request_clear(100));
  assert!(!delivery.request_clear(499), "the notice for the incarnation before UID 500 waits already");
  assert!(delivery.clear_delivery(1));
  assert!(delivery.window().is_empty());
  assert_eq!(delivery.incarnation(), 2);
  assert_eq!(delivery.dead_letters(), &[10, 20]);
}
