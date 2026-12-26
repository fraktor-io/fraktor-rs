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

//! 1:1 MBT replay of `crates/remote/kernel/specs/interface/remote_quarantine_contract.qnt` against
//! `QuarantineAssociation` and `InboundQuarantineCheck` (#265).

extern crate fraktor_remote_testkit;

mod support {
  mod remote_mbt;

  pub(super) use remote_mbt::{call, load, mismatch};
}

use fraktor_actor_kernel_domain::actor::Address;
use fraktor_remote_kernel::kernel::{
  control::{ControlCodec, UniqueAddress},
  envelope::EnvelopeDecoder,
  quarantine::{
    association::{QuarantineAssociation, QuarantineNotice, QuarantineSendOutcome},
    inbound_quarantine_check::{InboundEnvelopeOrigin, InboundPacket, InboundPacketKind, InboundQuarantineEnvelope},
    InboundQuarantinedHandler, Quarantined,
  },
};
use fraktor_remote_kernel_domain::{
  framing::{FrameLength, StreamId},
  quarantine::QuarantineStreamState,
};
use serde_json::{json, Value};
use support::{call, load, mismatch};

fn unit(tag: &str) -> Value {
  json!({ "tag": tag, "value": { "#tup": [] } })
}

fn set_value(items: impl IntoIterator<Item = u64>) -> Value {
  json!({ "#set": items.into_iter().collect::<Vec<_>>() })
}

fn envelope_json(envelope: &InboundQuarantineEnvelope) -> Value {
  let packet = envelope.packet();
  let lane = match packet.lane() {
    | StreamId::Control => unit("Control"),
    | StreamId::Ordinary => unit("Ordinary"),
    | StreamId::Large => unit("Large"),
  };
  let kind = match packet.kind() {
    | InboundPacketKind::Payload => unit("Payload"),
    | InboundPacketKind::Heartbeat => unit("Heartbeat"),
    | InboundPacketKind::Quarantined => unit("Quarantined"),
  };
  let origin = match envelope.origin() {
    | InboundEnvelopeOrigin::CurrentAssociation => unit("CurrentAssociation"),
    | InboundEnvelopeOrigin::RemovedAssociation(p) => json!({
      "tag": "RemovedAssociation",
      "value": { "known": p.is_known(), "marked": p.is_quarantined(), "harmless": p.is_harmless() }
    }),
  };
  json!({
    "packet": { "uid": packet.origin_uid(), "lane": lane, "kind": kind, "propagateHarmless": packet.propagate_harmless() },
    "origin": origin,
  })
}

fn send_outcome_json(outcome: QuarantineSendOutcome) -> Value {
  match outcome {
    | QuarantineSendOutcome::OrdinarySent(uid) => json!({ "tag": "OrdinarySent", "value": uid }),
    | QuarantineSendOutcome::ProbeSent => unit("ProbeSent"),
    | QuarantineSendOutcome::ControlSent => unit("ControlSent"),
    | QuarantineSendOutcome::Dropped => unit("SendDropped"),
  }
}

fn parse_packet(expr: &str) -> InboundPacket {
  if expr == "parkedPacket" {
    return InboundPacket::new(1, StreamId::Ordinary, InboundPacketKind::Payload, false);
  }
  let (name, args) = call(expr);
  assert_eq!(name, "packet", "unexpected packet expression {expr}");
  let lane = match args[1] {
    | "Control" => StreamId::Control,
    | "Ordinary" => StreamId::Ordinary,
    | "Large" => StreamId::Large,
    | other => panic!("unexpected lane {other}"),
  };
  let kind = match args[2] {
    | "Payload" => InboundPacketKind::Payload,
    | "Heartbeat" => InboundPacketKind::Heartbeat,
    | "Quarantined" => InboundPacketKind::Quarantined,
    | other => panic!("unexpected kind {other}"),
  };
  InboundPacket::new(args[0].parse().expect("uid"), lane, kind, args[3] == "true")
}

struct Harness {
  association: QuarantineAssociation,
  outcome: Value,
}

impl Harness {
  fn new() -> Self {
    Self { association: QuarantineAssociation::default(), outcome: unit("NoOutcome") }
  }

  fn apply(&mut self, action: &str) -> Value {
    let (name, args) = call(action);
    match name {
      | "init" => *self = Self::new(),
      | "handshake" | "handshakeWith" => {
        if self.association.handshake(args[0].parse().expect("uid")) {
          self.outcome = unit("NoOutcome");
        }
      },
      | "requestQuarantine" | "requestQuarantineWith" => {
        let before = self.association.notice();
        assert!(self.association.request_quarantine(args[0].parse().expect("uid"), args[1] == "true"));
        if self.association.notice() != before {
          self.outcome = unit("NoOutcome");
        }
      },
      | "beginNotice" => assert!(self.association.begin_notice().is_some()),
      | "finishNotice" => assert!(self.association.finish_notice()),
      | "offerOrdinary" | "reentrantSend" | "reentrantOffer" => {
        self.outcome = send_outcome_json(self.association.offer_ordinary());
      },
      | "sendProbe" => self.outcome = send_outcome_json(self.association.send_probe()),
      | "sendControl" => self.outcome = send_outcome_json(self.association.send_control()),
      | "deferInbound" | "deferInboundWith" => {
        let accepted = self.association.defer_inbound(parse_packet(args[0]));
        assert_eq!(accepted, self.association.parked_frame().is_some());
      },
      | "checkInbound" | "checkInboundWith" => {
        let d = self.association.check_inbound().expect("parked frame exists");
        self.outcome = json!({
          "tag": "Checked",
          "value": { "envelope": envelope_json(d.envelope()), "delivered": d.delivered(), "replied": d.replied() }
        });
      },
      | "receiveQuarantinedNotice" | "receiveQuarantinedNoticeWith" => {
        let address_matches = args[0] == "true";
        let local_uid: u64 = args[1].parse().expect("local_uid");
        let target_uid: u64 = args[2].parse().expect("target_uid");
        let published = deliver_quarantined_notice_wire(address_matches, local_uid, target_uid);
        self.outcome = json!({
          "tag": "NoticeHandled",
          "value": {
            "addressMatches": address_matches,
            "localUid": local_uid,
            "targetUid": target_uid,
            "published": published,
          }
        });
      },
      | "tickUnused" => assert!(self.association.tick_unused()),
      | "stopIdleLanes" | "stopWith" => {
        if self.association.stop_idle_lanes() {
          self.outcome = unit("NoOutcome");
        }
      },
      | "removeUnused" | "removeWith" => {
        if self.association.remove_unused() {
          self.outcome = unit("NoOutcome");
        }
      },
      | "recreate" => {
        if self.association.recreate() {
          self.outcome = unit("NoOutcome");
        }
      },
      | other => panic!("unexpected Quint action: {other}"),
    }
    self.observe()
  }

  fn observe(&self) -> Value {
    let streams = match self.association.streams() {
      | QuarantineStreamState::Active => unit("Active"),
      | QuarantineStreamState::Idle => unit("Idle"),
      | QuarantineStreamState::Removed => unit("Removed"),
    };
    let frame = match self.association.parked_frame() {
      | None => unit("NoFrame"),
      | Some(env) => json!({ "tag": "PendingFrame", "value": envelope_json(env) }),
    };
    let notice = match self.association.notice() {
      | QuarantineNotice::None => unit("NoNotice"),
      | QuarantineNotice::Pending { uid } => json!({ "tag": "PendingNotice", "value": uid }),
      | QuarantineNotice::Publishing { uid, harmless } => {
        json!({ "tag": "PublishingNotice", "value": { "uid": uid, "harmless": harmless } })
      },
    };
    json!({
      "association": {
        "uid": self.association.uid().unwrap_or(0),
        "incarnation": self.association.incarnation(),
        "known": set_value(self.association.known().iter().copied()),
        "quarantined": set_value(self.association.quarantined().iter().copied()),
        "harmless": set_value(self.association.harmless().iter().copied()),
        "retained": set_value(self.association.quarantined().iter().copied()),
        "streams": streams,
        "stopArmed": self.association.stop_armed(),
        "unusedTicks": self.association.unused_ticks(),
        "frame": frame,
        "notice": notice,
        "outcome": self.outcome,
      }
    })
  }
}

#[test]
fn remote_quarantine_runs_replay() {
  for (run, rows) in load::<Value>(include_str!("remote_quarantine_traces.json")) {
    let mut harness = Harness::new();
    let diff = mismatch(&rows, |action| harness.apply(action));
    assert!(diff.is_none(), "{run}: {diff:#?}");
  }
}

#[test]
fn remote_quarantine_rejects_each_mutant() {
  let traces = load::<Value>(include_str!("remote_quarantine_bug_runs_traces.json"));
  let (s1, s0, f, tr) = (set_value([1]), set_value([]), json!(false), json!(true));
  let cases = [
    ("bugPublishBeforeInstallingMarkerTest", 2, "requestQuarantineWith(1, false, false)", "/quarantined", &s1, &s0),
    (
      "bugForwardParkedFrameAfterQuarantineTest",
      4,
      "checkInboundWith(BypassMarker)",
      "/outcome/value/delivered",
      &f,
      &tr,
    ),
    (
      "bugReentrantSendBypassesGateTest",
      4,
      "reentrantOffer(true)",
      "/outcome/tag",
      &json!("SendDropped"),
      &json!("OrdinarySent"),
    ),
    ("bugIdleStopErasesMarkerTest", 5, "stopWith(false)", "/quarantined", &s1, &s0),
    ("bugHandshakeErasesOldMarkerTest", 5, "handshakeWith(2, false)", "/quarantined", &s1, &s0),
    ("bugReplyToQuarantineNoticeTest", 6, "checkInboundWith(BypassReplyRules)", "/outcome/value/replied", &f, &tr),
    ("bugRemoveBeforeUnusedDeadlineTest", 5, "removeWith(false)", "/streams/tag", &json!("Active"), &json!("Removed")),
    (
      "bugAcceptInboundOnRemovedAssociationTest",
      8,
      "deferInboundWith(parkedPacket, true)",
      "/frame/tag",
      &json!("NoFrame"),
      &json!("PendingFrame"),
    ),
    (
      "bugCheckParkedFrameAgainstReplacementTest",
      9,
      "checkInboundWith(UseReplacement)",
      "/outcome/value/delivered",
      &f,
      &tr,
    ),
    ("bugDropPreHandshakeInboundTest", 2, "checkInboundWith(RequireKnownOrigin)", "/outcome/value/delivered", &tr, &f),
    (
      "bugPublishQuarantinedNoticeWrongUidTest",
      1,
      "receiveQuarantinedNoticeWith(true, 1, 2, true, false)",
      "/outcome/value/published",
      &f,
      &tr,
    ),
    (
      "bugPublishQuarantinedNoticeWrongAddressTest",
      1,
      "receiveQuarantinedNoticeWith(false, 1, 1, false, true)",
      "/outcome/value/published",
      &f,
      &tr,
    ),
  ];
  for (run, exp_step, exp_act, ptr, exp_actual, exp_mutant) in cases {
    let mut h = Harness::new();
    let d = mismatch(&traces[run], |a| h.apply(a)).expect("the mutant diverges");
    assert_eq!((d.step, d.action.as_str()), (exp_step, exp_act), "{run}");
    assert_eq!(
      (d.actual["association"].pointer(ptr), d.expected["association"].pointer(ptr)),
      (Some(exp_actual), Some(exp_mutant)),
      "{run}"
    );
  }
}

#[test]
fn inbound_quarantine_check_suppresses_heartbeat_and_quarantined_replies_and_drops_all_lanes() {
  let mut assoc = QuarantineAssociation::default();
  // Pre-handshake unknown origin (known=false, quarantined=false) must be forwarded
  // (`InboundQuarantineCheck.scala:75-77`).
  assert!(assoc.defer_inbound(InboundPacket::new(999, StreamId::Control, InboundPacketKind::Payload, false)));
  let pre = assoc.check_inbound().expect("pre-handshake checked");
  assert!(pre.delivered() && !pre.replied());
  assert!(assoc.handshake(101) && assoc.request_quarantine(101, false));
  assert_eq!(assoc.begin_notice(), Some((101, false)));
  assert!(assoc.finish_notice());
  for kind in [InboundPacketKind::Heartbeat, InboundPacketKind::Quarantined] {
    assert!(assoc.defer_inbound(InboundPacket::new(101, StreamId::Control, kind, true)));
    let d = assoc.check_inbound().expect("control checked");
    assert!(!d.delivered() && !d.replied());
  }
  assert!(assoc.handshake(202) && assoc.incarnation() == 2);
  assert_eq!(assoc.offer_ordinary(), QuarantineSendOutcome::OrdinarySent(202));
  for lane in [StreamId::Control, StreamId::Ordinary, StreamId::Large] {
    assert!(assoc.defer_inbound(InboundPacket::new(101, lane, InboundPacketKind::Payload, false)));
    let d = assoc.check_inbound().expect("old uid checked");
    assert!(!d.delivered() && d.replied());
  }
  assert!(assoc.defer_inbound(InboundPacket::new(202, StreamId::Large, InboundPacketKind::Payload, false)));
  let allowed = assoc.check_inbound().expect("new uid checked");
  assert!(allowed.delivered() && !allowed.replied());
}

fn deliver_quarantined_notice_wire(address_matches: bool, local_uid: u64, target_uid: u64) -> bool {
  let local_addr = Address::with_host_port("pekko", "local-sys", "127.0.0.1", 25520);
  let remote_addr = Address::with_host_port("pekko", "remote-sys", "127.0.0.1", 25521);
  let target_addr = if address_matches {
    local_addr.clone()
  } else {
    Address::with_host_port("pekko", "other-sys", "127.0.0.1", 25522)
  };
  let notice = Quarantined::new(UniqueAddress::new(remote_addr, 99), UniqueAddress::new(target_addr, target_uid));
  let frame = ControlCodec::encode_quarantined(&notice, 99).expect("encodable Quarantined control frame");
  let mut decoder = EnvelopeDecoder::new();
  decoder.acquire(frame[FrameLength::WIDTH..].to_vec()).expect("idle decoder");
  let envelope = decoder.decode().expect("valid Quarantined control envelope");
  let decoded = ControlCodec::decode_quarantined(envelope).expect("decodable Quarantined").expect("Quarantined notice");
  let handler = InboundQuarantinedHandler::new(UniqueAddress::new(local_addr, local_uid));
  let mut published = Vec::new();
  let emitted = handler.handle_with(&decoded, |event| published.push(event));
  assert_eq!(emitted, !published.is_empty());
  emitted
}

fn removed_association() -> QuarantineAssociation {
  let mut assoc = QuarantineAssociation::default();
  assert!(assoc.handshake(1) && assoc.request_quarantine(1, false));
  assert_eq!(assoc.begin_notice(), Some((1, false)));
  assert!(assoc.finish_notice() && assoc.tick_unused() && assoc.tick_unused() && assoc.remove_unused());
  assert_eq!(assoc.streams(), QuarantineStreamState::Removed);
  assoc
}

#[test]
fn removed_association_rejects_inbound_packets() {
  let packet = InboundPacket::new(1, StreamId::Ordinary, InboundPacketKind::Payload, false);
  let mut removed = removed_association();
  let accepted = removed.defer_inbound(packet);
  let decision = removed.check_inbound();
  assert!(!accepted && decision.is_none(), "removed association accepted={accepted} decision={decision:?}");

  let mut recreated = removed_association();
  let accepted = recreated.defer_inbound(packet);
  assert!(recreated.recreate() && recreated.handshake(1));
  let decision = recreated.check_inbound();
  assert!(!accepted && decision.is_none(), "recreated association accepted={accepted} decision={decision:?}");
}
