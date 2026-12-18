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

//! 1:1 MBT replay of `crates/fraktor-remote-kernel/specs/remote_system_message.qnt` against
//! `SystemMessageDelivery` and `SystemMessageAcker` (#441).

mod support {
  mod remote_mbt;

  pub(super) use remote_mbt::{call, load, mismatch};
}

use std::collections::BTreeSet;

use fraktor_remote_kernel::kernel::system_message::{
  acker::SystemMessageAcker,
  delivery::{AdmittedReply, DeliveryCallback, DeliveryDecision, OfferOutcome, SystemMessageDelivery},
  SystemMessageReply,
};
use fraktor_remote_kernel_domain::system_message::{DeliveryPhase, ReplyKind, SeqNo};
use serde_json::{json, Value};
use support::{call, load, mismatch};

fn unit(tag: &str) -> Value {
  json!({ "tag": tag, "value": { "#tup": [] } })
}

fn set_value(items: impl IntoIterator<Item = u64>) -> Value {
  json!({ "#set": items.into_iter().collect::<Vec<_>>() })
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

fn parse_reply(expr: &str) -> SystemMessageReply {
  let (name, args) = call(expr);
  assert_eq!(name, "reply", "unexpected reply expression {expr}");
  let kind = match args[0] {
    | "Ack" => ReplyKind::Ack,
    | "Nack" => ReplyKind::Nack,
    | other => panic!("unexpected reply kind {other}"),
  };
  let uid: u64 = args[1].parse().expect("reply uid");
  let seq: u64 = args[2].parse().expect("reply seq");
  SystemMessageReply::new(kind, uid, SeqNo::new(seq))
}

struct Harness {
  delivery: SystemMessageDelivery<u64>,
  acker: SystemMessageAcker,
  wire: BTreeSet<u64>,
  next_payload: u64,
}

impl Harness {
  fn new() -> Self {
    Self {
      delivery: SystemMessageDelivery::new(1, 2, 2, 2),
      acker: SystemMessageAcker::new(),
      wire: BTreeSet::new(),
      next_payload: 1,
    }
  }

  fn apply(&mut self, action: &str) -> Value {
    let (name, args) = call(action);
    match name {
      | "init" => *self = Self::new(),
      | "offer" | "offerWith" => {
        let payload = self.next_payload;
        self.next_payload += 1;
        match self.delivery.offer(payload) {
          | OfferOutcome::Sent(env) => {
            self.wire.insert(env.seq_no().raw());
          },
          | OfferOutcome::Expired => self.wire.clear(),
          | OfferOutcome::Buffered(_) | OfferOutcome::OverflowQuarantined | OfferOutcome::Rejected => {},
        }
      },
      | "loseCopy" => {
        let seq: u64 = args[0].parse().expect("seq");
        assert!(self.wire.remove(&seq), "wire must contain {seq}");
      },
      | "receive" | "receiveWith" => {
        let from: u64 = args[0].parse().expect("from");
        let seq: u64 = args[1].parse().expect("seq");
        assert!(self.acker.receive(from, SeqNo::new(seq)).is_some());
      },
      | "acceptReply" => {
        let receipt = self.acker.last_receipt().expect("receipt exists");
        assert_eq!(receipt.origin_uid(), 1);
        let reply = SystemMessageReply::new(receipt.reply_kind(), self.delivery.peer(), receipt.reply_seq());
        assert!(self.delivery.defer_reply(reply));
      },
      | "untrustedReply" | "deferReplyWith" => {
        let _admitted = self.delivery.defer_reply(parse_reply(args[0]));
      },
      | "beginReply" => {
        assert!(self.delivery.begin_reply().is_some());
      },
      | "completeReply" | "completeReplyWith" => {
        assert!(self.delivery.complete_reply().is_some());
      },
      | "resendTick" | "resendTickWith" => {
        assert!(self.delivery.resend_tick());
        if self.delivery.decision() == DeliveryDecision::Expired {
          self.wire.clear();
        }
      },
      | "resend" | "resendWith" | "reentrantResend" => {
        if let Some(env) = self.delivery.resend() {
          self.wire.insert(env.seq_no().raw());
        }
      },
      | "idleTransport" => {
        assert!(self.delivery.idle_transport());
        self.wire.clear();
      },
      | "resumeTransport" => {
        assert!(self.delivery.resume_transport());
      },
      | "upstreamFinished" => {
        assert!(self.delivery.upstream_finished());
      },
      | "waitWithoutAck" => {
        assert!(self.delivery.wait_without_ack());
      },
      | "stopStage" | "stopWith" => {
        assert!(self.delivery.stop());
        self.wire.clear();
      },
      | "requestClear" => {
        let inc: u64 = args[0].parse().expect("incarnation");
        assert!(self.delivery.request_clear(inc));
      },
      | "clearDelivery" => {
        let inc: u64 = args[0].parse().expect("incarnation");
        assert!(self.delivery.clear_delivery(inc));
      },
      | "newIncarnation" => {
        assert!(self.delivery.new_incarnation(2));
        self.acker.reset();
        self.wire.clear();
      },
      | other => panic!("unexpected Quint action: {other}"),
    }
    self.observe()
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
        "clearNotices": set_value(self.delivery.clear_notices().iter().copied()),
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

#[test]
fn remote_system_message_runs_replay() {
  let runs = load::<Value>(include_str!("remote_system_message_traces.json"));
  assert_eq!(runs.len(), 11);
  for (run, rows) in runs {
    let mut harness = Harness::new();
    let diff = mismatch(&rows, |action| harness.apply(action));
    assert!(diff.is_none(), "{run}: {diff:#?}");
  }
}

#[test]
fn remote_system_message_rejects_each_mutant() {
  let traces = load::<Value>(include_str!("remote_system_message_bug_runs_traces.json"));
  assert_eq!(traces.len(), 11);
  let (s1, s0, s12, s123) = (set_value([1]), set_value([]), set_value([1, 2]), set_value([1, 2, 3]));
  let cases = [
    ("bugForgetSentBeforeAckTest", 1, "offerWith(true, false, true)", "/pending", &s1, &s0),
    ("bugOverflowWithoutQuarantineTest", 3, "offerWith(false, true, true)", "/pending", &s12, &s123),
    (
      "bugDeliverDuplicateTest",
      2,
      "receiveWith(2, 1, false, true)",
      "/reception/value/delivered",
      &json!(false),
      &json!(true),
    ),
    ("bugShareSequenceAcrossSendersTest", 3, "receiveWith(2, 1, true, false)", "/otherSender", &json!(1), &json!(0)),
    (
      "bugAcceptOldUidReplyTest",
      2,
      "deferReplyWith(reply(Ack, 2, 1), false)",
      "/waitingReplies",
      &json!([]),
      &json!([{ "peerAtReceipt": 1, "reply": { "kind": unit("Ack"), "seq": 1, "uid": 2 } }]),
    ),
    ("bugAcceptFutureReplyTest", 4, "completeReplyWith(TrustFuture)", "/acked", &json!(0), &json!(1)),
    ("bugSkipAckThreeTest", 12, "completeReplyWith(SkipAckThree)", "/acked", &json!(3), &json!(1)),
    ("bugRetryInsideAckCallbackTest", 7, "resendWith(true)", "/retryHead", &json!(1), &json!(2)),
    ("bugKeepUnexecutedOnStopTest", 7, "stopWith(false)", "/pending", &s0, &s12),
    ("bugOfferAfterDeadlineTest", 4, "offerWith(true, true, false)", "/phase/tag", &json!("Stopped"), &json!("Open")),
    ("bugRetryAfterDeadlineTest", 4, "resendTickWith(false)", "/phase/tag", &json!("Stopped"), &json!("Open")),
  ];
  for (run, exp_step, exp_act, ptr, exp_actual, exp_mutant) in cases {
    let mut harness = Harness::new();
    let diff = mismatch(&traces[run], |action| harness.apply(action)).expect("mutant must diverge");
    assert_eq!((diff.step, diff.action.as_str()), (exp_step, exp_act), "{run}");
    assert_eq!(
      (diff.actual["delivery"].pointer(ptr), diff.expected["delivery"].pointer(ptr)),
      (Some(exp_actual), Some(exp_mutant)),
      "{run}"
    );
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
fn request_clear_accepts_non_adjacent_prior_peer_uid() {
  let mut delivery = SystemMessageDelivery::new(100, 2, 2, 2);
  assert!(matches!(delivery.offer(10_u64), OfferOutcome::Sent(_)));
  assert!(matches!(delivery.offer(20_u64), OfferOutcome::Sent(_)));
  assert!(delivery.new_incarnation(500));
  assert!(!delivery.request_clear(499));
  assert!(delivery.request_clear(100));
  assert!(delivery.clear_delivery(100));
  assert!(delivery.window().is_empty());
  assert_eq!(delivery.incarnation(), 500);
  assert_eq!(delivery.dead_letters(), &[10, 20]);
}
