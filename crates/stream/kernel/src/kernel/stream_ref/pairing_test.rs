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

//! Replays `stream_ref_pairing.qnt` through the claim, the resolver and both
//! endpoint state machines. The probe is the wire, the timers and death watch:
//! it acts only on the commands the state machines return.

use std::{collections::BTreeMap, format, string::String, vec::Vec};

use fraktor_actor_kernel::kernel::actor::{actor_path::RootActorPath, address::AddressFromUriString};
use serde::Deserialize;

use crate::kernel::stream_ref::{
  DownstreamFinish, MaterializationClaim, SinkRefState, SourceRefState, StreamRefCommand, StreamRefMessage,
  StreamRefResolver, StreamRefTimer, UpstreamFinish,
};

// The spec's addresses: LOCAL (no host), DEFAULT_ADDRESS and a foreign one.
const ADDRESSES: [&str; 3] = ["pekko://fraktor", "pekko://fraktor@host1:2552", "pekko://fraktor@host2:2552"];

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct State {
  attempts_left: usize,
  successes: usize,
  failures: usize,
  claimed: bool,
  stale_reads: usize,
  ref_kind: usize,
  ref_path: usize,
  ref_addr: usize,
  resolved_kind: usize,
  resolved_path: usize,
  resolved_addr: usize,
  src_st: usize,
  snk_st: usize,
  to_snk: usize,
  to_src: usize,
  src_cancel_timer: bool,
  snk_deadline_timer: bool,
  src_term_pending: bool,
  snk_term_pending: bool,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  p: State,
}
type Traces = BTreeMap<String, Vec<Row>>;

#[derive(Default)]
struct Endpoint {
  inbox: Option<StreamRefMessage>,
  unwatched_partner: bool,
  cancel_deadline: bool,
  termination_deadline: bool,
  terminated_pending: bool,
}

fn carry_out(commands: Vec<StreamRefCommand>, own: &mut Endpoint, partner: &mut Endpoint) {
  for command in commands {
    match command {
      | StreamRefCommand::SendToPartner(message) => partner.inbox = Some(message),
      | StreamRefCommand::UnwatchPartner => own.unwatched_partner = true,
      | StreamRefCommand::Schedule(StreamRefTimer::CancellationDeadline) => own.cancel_deadline = true,
      | StreamRefCommand::Schedule(StreamRefTimer::TerminationDeadline) => own.termination_deadline = true,
      | StreamRefCommand::CancelTimer(StreamRefTimer::CancellationDeadline) => own.cancel_deadline = false,
      | StreamRefCommand::CompleteStage | StreamRefCommand::CancelStage | StreamRefCommand::FailStage => {
        own.cancel_deadline = false;
        own.termination_deadline = false;
        own.terminated_pending = true;
      },
      | other @ (StreamRefCommand::WatchPartner
      | StreamRefCommand::CancelTimer(_)
      | StreamRefCommand::PullUpstream
      | StreamRefCommand::BufferElement
      | StreamRefCommand::PushDownstream
      | StreamRefCommand::Schedule(StreamRefTimer::SubscriptionTimeout | StreamRefTimer::DemandRedelivery)) => {
        panic!("the termination exchange never issues {other:?}")
      },
    }
  }
}

fn message_code(message: Option<StreamRefMessage>) -> usize {
  match message {
    | None => 0,
    | Some(StreamRefMessage::RemoteStreamCompleted { .. }) => 1,
    | Some(StreamRefMessage::Ack) => 2,
    | Some(other) => panic!("the termination exchange never sends {other:?}"),
  }
}

fn root(address: usize) -> RootActorPath {
  RootActorPath::new(AddressFromUriString::apply(ADDRESSES[address]))
}

struct Probe {
  claim: MaterializationClaim,
  attempts: usize,
  successes: usize,
  resolver: StreamRefResolver,
  reference: (usize, usize, usize),
  resolved: (usize, usize, usize),
  source: SourceRefState,
  sink: SinkRefState,
  src: Endpoint,
  snk: Endpoint,
}

impl Probe {
  fn new() -> Self {
    Self {
      claim: MaterializationClaim::new(),
      attempts: 0,
      successes: 0,
      resolver: StreamRefResolver::new(root(1)),
      reference: (0, 0, 0),
      resolved: (0, 0, 0),
      source: SourceRefState::Running,
      sink: SinkRefState::Running,
      src: Endpoint::default(),
      snk: Endpoint::default(),
    }
  }

  // The defect actions drive the production call they corrupt; the replay
  // must then disagree with the defect's state.
  fn drive(&mut self, action: &str) {
    let (name, args) = match action.split_once('(') {
      | Some((name, rest)) => (name, rest.trim_end_matches(')').split(", ").map(argument).collect()),
      | None => (action, Vec::new()),
    };
    match name {
      | "init" | "idle" => {},
      | "materialize" | "bugRematerialize" | "bugCheckThenSetRead" | "bugCheckThenSetWrite" => self.materialize(),
      | "resolveRef" | "bugResolveWithoutAddress" => self.resolve(args[0], args[1], args[2]),
      | "srcDownstreamCancel" | "bugCancelWithoutDeadline" => {
        carry_out(self.source.on_downstream_finish(0, 0, DownstreamFinish::Cancelled), &mut self.src, &mut self.snk)
      },
      | "snkUpstreamComplete" | "bugStayRunningAfterCompletion" => {
        carry_out(self.sink.on_upstream_finish(0, UpstreamFinish::Completed), &mut self.snk, &mut self.src)
      },
      | "deliverToSnk" => {
        let commands = match self.snk.inbox.take() {
          | Some(StreamRefMessage::RemoteStreamCompleted { .. }) => self.sink.on_remote_stream_completed(),
          | other => panic!("the sink side never receives {other:?}"),
        };
        carry_out(commands, &mut self.snk, &mut self.src);
      },
      | "deliverToSrc" => {
        let commands = match self.src.inbox.take() {
          | Some(StreamRefMessage::RemoteStreamCompleted { .. }) => self.source.on_remote_stream_completed(0),
          | Some(StreamRefMessage::Ack) => self.source.on_ack(),
          | other => panic!("the source side never receives {other:?}"),
        };
        carry_out(commands, &mut self.src, &mut self.snk);
      },
      | "srcCancelTimerFires" => {
        self.src.cancel_deadline = false;
        carry_out(self.source.on_timer(StreamRefTimer::CancellationDeadline), &mut self.src, &mut self.snk);
      },
      | "snkDeadlineFires" => {
        self.snk.termination_deadline = false;
        carry_out(self.sink.on_timer(StreamRefTimer::TerminationDeadline), &mut self.snk, &mut self.src);
      },
      | "deliverSrcTerminated" => {
        self.src.terminated_pending = false;
        if !self.snk.unwatched_partner {
          carry_out(self.sink.on_partner_terminated(), &mut self.snk, &mut self.src);
        }
      },
      | "deliverSnkTerminated" => {
        self.snk.terminated_pending = false;
        if !self.src.unwatched_partner {
          carry_out(self.source.on_partner_terminated(), &mut self.src, &mut self.snk);
        }
      },
      | other => panic!("unknown action {other}"),
    }
  }

  fn materialize(&mut self) {
    self.attempts += 1;
    if self.claim.try_claim() {
      self.successes += 1;
    }
  }

  // The kind is the static type of the reference, as in Pekko's two overloads.
  fn resolve(&mut self, kind: usize, path: usize, address: usize) {
    let partner = root(address).with_child("user").with_child(&format!("p{path}"));
    let serialized = self.resolver.to_serialization_format(&partner);
    let resolved = self.resolver.resolve(&serialized).expect("a serialized partner path parses");
    let resolved_path = resolved.name().strip_prefix('p').and_then(|n| n.parse().ok()).expect("partner name");
    let resolved_address = (0..ADDRESSES.len()).find(|a| *resolved.root() == root(*a)).expect("known address");
    self.reference = (kind, path, address);
    self.resolved = (kind, resolved_path, resolved_address);
  }

  fn observe(&self) -> State {
    State {
      attempts_left: 3 - self.attempts,
      successes: self.successes,
      failures: self.attempts - self.successes,
      claimed: self.successes > 0,
      stale_reads: 0,
      ref_kind: self.reference.0,
      ref_path: self.reference.1,
      ref_addr: self.reference.2,
      resolved_kind: self.resolved.0,
      resolved_path: self.resolved.1,
      resolved_addr: self.resolved.2,
      src_st: match self.source {
        | SourceRefState::Running => 0,
        | SourceRefState::WaitingForCancelAck => 1,
        | SourceRefState::Stopped => 2,
        | state @ (SourceRefState::AwaitingPartner
        | SourceRefState::AwaitingSubscription
        | SourceRefState::UpstreamCompleted
        | SourceRefState::UpstreamTerminated) => {
          panic!("the spec has no source state for {state:?}")
        },
      },
      snk_st: match self.sink {
        | SinkRefState::Running => 0,
        | SinkRefState::AwaitingPartnerTermination(_) => 1,
        | SinkRefState::WaitingForFinalSignal => 2,
        | SinkRefState::Stopped => 3,
      },
      to_snk: message_code(self.snk.inbox),
      to_src: message_code(self.src.inbox),
      src_cancel_timer: self.src.cancel_deadline,
      snk_deadline_timer: self.snk.termination_deadline,
      src_term_pending: self.src.terminated_pending,
      snk_term_pending: self.snk.terminated_pending,
    }
  }
}

fn argument(text: &str) -> usize {
  if text == "LOCAL" {
    0
  } else {
    text.parse().expect("integer argument")
  }
}

fn replay(rows: &[Row]) -> Option<(usize, State)> {
  let mut probe = Probe::new();
  for (index, row) in rows.iter().enumerate() {
    probe.drive(&row.action);
    let actual = probe.observe();
    if actual != row.p {
      return Some((index, actual));
    }
  }
  None
}

#[test]
fn replays_stream_ref_pairing() {
  let traces: Traces = serde_json::from_str(include_str!("../../../tests/stream_ref_pairing_traces.json")).unwrap();
  assert_eq!(traces.len(), 8);
  for (name, rows) in traces {
    if let Some((index, actual)) = replay(&rows) {
      assert_eq!(actual, rows[index].p, "{name} step {index} {}", rows[index].action);
    }
  }
}

#[test]
fn rejects_stream_ref_pairing_defects() {
  let traces: Traces =
    serde_json::from_str(include_str!("../../../tests/stream_ref_pairing_defects_traces.json")).unwrap();
  assert_eq!(traces.len(), 5);
  for (run, action, index) in [
    ("bugStayRunningAfterCompletionTest", "bugStayRunningAfterCompletion", 1),
    ("bugRematerializeTest", "bugRematerialize", 2),
    ("bugCheckThenSetTest", "bugCheckThenSetRead", 1),
    ("bugResolveWithoutAddressTest", "bugResolveWithoutAddress(1, 1, 2)", 1),
    ("bugCancelWithoutDeadlineTest", "bugCancelWithoutDeadline", 2),
  ] {
    let rows = &traces[run];
    let (first, actual) = replay(rows).expect("mutant survived");
    assert_eq!(first, index, "{run}");
    assert_eq!(rows[first].action, action);
    let mut corrected = rows[first].p.clone();
    match action {
      | "bugStayRunningAfterCompletion" => corrected.snk_st = 1,
      | "bugRematerialize" => {
        corrected.successes = 1;
        corrected.failures = 1;
      },
      | "bugCheckThenSetRead" => {
        corrected.stale_reads = 0;
        corrected.successes = 1;
        corrected.claimed = true;
      },
      | "bugCancelWithoutDeadline" => corrected.src_cancel_timer = true,
      | _ => corrected.resolved_addr = 2,
    }
    assert_eq!(actual, corrected, "{run}");
  }
}
