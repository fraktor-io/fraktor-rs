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

//! Port of `OutboundControlJunctionSpec.scala` (Pekko v2.0.0, 1 case) plus 1:1 MBT replay and
//! negative controls for `remote_control_junction.qnt`.

extern crate fraktor_remote_testkit;

mod support {
  mod remote_mbt;

  pub(super) use remote_mbt::{call, load, mismatch};
}

use fraktor_remote_kernel::kernel::{
  control_junction::{
    InboundControlAction, InboundControlJunction, JunctionMessage, OutboundControlAction, OutboundControlJunction,
  },
  queue_distribution::{ActorSelectionQueueDistributor as Dist, SelectionEnvelope, SelectionPathElement as Elem},
};
use serde_json::{json, Value};
use support::{call, load, mismatch};

#[test]
fn control_messages_must_be_injected_via_side_channel() {
  let mut j = OutboundControlJunction::new(16);
  assert_eq!(j.send_control_message("Control1"), OutboundControlAction::Buffered);
  assert_eq!(j.request(1), vec![JunctionMessage::Control("Control1")]);
  assert_eq!(j.on_push("msg1"), OutboundControlAction::Buffered);
  assert_eq!(j.request(1), vec![JunctionMessage::Ordinary("msg1")]);
  assert_eq!(j.on_push("msg2"), OutboundControlAction::Buffered);
  assert_eq!(j.request(1), vec![JunctionMessage::Ordinary("msg2")]);
  assert_eq!(j.send_control_message("Control2"), OutboundControlAction::Buffered);
  assert_eq!(j.on_push("msg3"), OutboundControlAction::Buffered);
  let drained = j.request(10);
  assert_eq!(drained.len(), 2);
  assert!(drained.contains(&JunctionMessage::Ordinary("msg3")));
  assert!(drained.contains(&JunctionMessage::Control("Control2")));
  assert_eq!(j.send_control_message("Control3"), OutboundControlAction::Emit(JunctionMessage::Control("Control3")));
  assert!(j.stop().is_empty());
  assert!(j.is_stopped());
}

fn bi(v: usize) -> Value {
  json!({ "#bigint": v.to_string() })
}

struct Harness {
  inbound: InboundControlJunction,
  in_fwd: usize,
  in_notified: usize,
  outbound: OutboundControlJunction<u32>,
  out_emitted: usize,
  out_lanes: usize,
  in_lanes: usize,
  last_out_idx: usize,
  last_in_lane: usize,
}

impl Harness {
  fn new() -> Self {
    Self {
      inbound: InboundControlJunction::new(),
      in_fwd: 0,
      in_notified: 0,
      outbound: OutboundControlJunction::new(2),
      out_emitted: 0,
      out_lanes: 3,
      in_lanes: 3,
      last_out_idx: Dist::ORDINARY_QUEUE_INDEX,
      last_in_lane: 0,
    }
  }

  fn state(&self) -> Value {
    json!({
      "inObservers": bi(self.inbound.observer_ids().len()), "inDemand": bi(self.inbound.demand()),
      "inForwarded": bi(self.in_fwd), "inNotified": bi(self.in_notified), "inStopped": self.inbound.is_stopped(),
      "outBufLen": bi(self.outbound.buffered_len()), "outDemand": bi(self.outbound.demand()),
      "outEmitted": bi(self.out_emitted), "outDroppedControl": bi(self.outbound.dropped_control_count() as usize),
      "outStopped": self.outbound.is_stopped(), "lastOutboundIdx": bi(self.last_out_idx), "lastInboundLane": bi(self.last_in_lane),
    })
  }

  fn apply(&mut self, action: &str) -> Value {
    let (name, args) = call(action);
    match name {
      | "initWith" => {
        self.inbound = InboundControlJunction::new();
        (self.in_fwd, self.in_notified, self.out_emitted) = (0, 0, 0);
        self.outbound = OutboundControlJunction::new(args[0].parse().expect("cap"));
        self.out_lanes = args[1].parse().expect("oLanes");
        self.in_lanes = args[2].parse().expect("iLanes");
        (self.last_out_idx, self.last_in_lane) = (Dist::ORDINARY_QUEUE_INDEX, 0);
      },
      | "attachObserver" => assert!(self.inbound.attach().expect("attach") >= 1),
      | "detachObserver" => {
        if let Some(&id) = self.inbound.observer_ids().last() {
          assert!(self.inbound.detach(id));
        }
      },
      | "requestInbound" => {
        self.inbound.request(args[0].parse().expect("n"));
      },
      | "pushInboundOrdinary" => match self.inbound.on_push(JunctionMessage::Ordinary(1_u32)) {
        | InboundControlAction::ForwardDownstream(_) => self.in_fwd += 1,
        | other => panic!("expected ForwardDownstream, got {other:?}"),
      },
      | "pushInboundControl" => match self.inbound.on_push(JunctionMessage::Control(1_u32)) {
        | InboundControlAction::NotifyControl { observers, .. } => self.in_notified += observers.len(),
        | other => panic!("expected NotifyControl, got {other:?}"),
      },
      | "stopInbound" => assert!(self.inbound.stop().len() <= 3 && self.inbound.is_stopped()),
      | "sendControl" => {
        if matches!(self.outbound.send_control_message(1_u32), OutboundControlAction::Emit(_)) {
          self.out_emitted += 1;
        }
      },
      | "pushOutboundOrdinary" => match self.outbound.on_push(1_u32) {
        | OutboundControlAction::Emit(_) => self.out_emitted += 1,
        | OutboundControlAction::Buffered => {},
        | OutboundControlAction::Dropped(msg) => panic!("unexpected drop: {msg:?}"),
      },
      | "requestOutbound" => self.out_emitted += self.outbound.request(args[0].parse().expect("n")).len(),
      | "stopOutbound" => assert!(self.outbound.stop().len() <= 4 && self.outbound.is_stopped()),
      | "routeSelection" => {
        let child = match args[0].parse::<usize>().expect("pathId") {
          | 0 => "echoA2",
          | 1 => "echoB2",
          | _ => "echoC2",
        };
        let path = vec![Elem::ChildName("user".into()), Elem::ChildName(child.into())];
        self.last_out_idx = Dist::outbound_queue_index(&path, self.out_lanes);
        let hash =
          Dist::path_hash_from_bytes(&SelectionEnvelope::from_elements(path).encode_protobuf()).expect("proto");
        self.last_in_lane = Dist::inbound_lane(hash, 17, self.in_lanes);
      },
      | other => panic!("unexpected Quint action: {other}"),
    }
    self.state()
  }
}

#[test]
fn remote_control_junction_replay() {
  for (run, rows) in load::<Value>(include_str!("remote_control_junction_traces.json")) {
    let mut h = Harness::new();
    let diff = mismatch(&rows, |action| h.apply(action));
    assert!(diff.is_none(), "{run}: {diff:#?}");
  }
}

#[test]
fn remote_control_junction_rejects_mutants() {
  let mutants = [
    (
      include_str!("remote_control_junction_control_bypasses_cap_traces.json"),
      "outboundInjectionAndBackpressureTest",
      7,
      "sendControl",
    ),
    (
      include_str!("remote_control_junction_inbound_control_consumes_demand_traces.json"),
      "inboundSideChannelTest",
      4,
      "pushInboundControl",
    ),
    (
      include_str!("remote_control_junction_stop_leaks_observers_traces.json"),
      "inboundSideChannelTest",
      8,
      "stopInbound",
    ),
  ];
  for (fixture, run, exp_step, exp_act) in mutants {
    let traces = load::<Value>(fixture);
    let mut h = Harness::new();
    let diff = mismatch(&traces[run], |action| h.apply(action)).expect("mutant diverges");
    assert_eq!((diff.step, diff.action.as_str()), (exp_step, exp_act), "{run}");
  }
}
