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

//! Replays `stream_ref_sink_stage.qnt` through [`SinkRefStage`]. The probe is
//! the interpreter, the wire, the timers and death watch: it pushes only after
//! a pull and acts only on the commands the stage returns.

use core::num::NonZeroU64;
use std::{collections::BTreeMap, string::String, vec::Vec};

use serde::Deserialize;

use crate::kernel::stream_ref::{
  SinkRefStage, SinkRefState, StreamRefCommand, StreamRefMessage, StreamRefTimer, UpstreamFinish,
};

const HANDSHAKE: StreamRefCommand = StreamRefCommand::SendToPartner(StreamRefMessage::OnSubscribeHandshake);
const CANCEL_SUBSCRIPTION_TIMEOUT: StreamRefCommand =
  StreamRefCommand::CancelTimer(StreamRefTimer::SubscriptionTimeout);

const MAX_DEMAND: u64 = 3;

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct State {
  st: usize,
  partner_known: bool,
  sub_timer: bool,
  term_timer: bool,
  demand_recv: u64,
  consumed: u64,
  pulled: bool,
  up_closed: bool,
  pending_outcome: usize,
  awaiting: usize,
  final_sent: bool,
  final_seq: u64,
  partner_terminated: bool,
  partner_signalled: bool,
  ack_sent: bool,
  sub_timeout_fired: bool,
  demand_decreased: bool,
  dup_seq: bool,
  sent_after_terminal: bool,
  timeout_ignored: bool,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  k: State,
}
type Traces = BTreeMap<String, Vec<Row>>;

fn outcome_code(finish: Option<UpstreamFinish>) -> usize {
  match finish {
    | None => 0,
    | Some(UpstreamFinish::Completed) => 1,
    | Some(UpstreamFinish::Failed) => 2,
  }
}

fn demand(value: u64) -> NonZeroU64 {
  NonZeroU64::new(value).expect("the spec delivers only positive demand")
}

#[derive(Default)]
struct Probe {
  stage: Option<SinkRefStage>,
  stopped: Option<usize>,
  sub_timer: bool,
  term_timer: bool,
  pull_requested: bool,
  final_signal: Option<(UpstreamFinish, u64)>,
  partner_terminated: bool,
  partner_signalled: bool,
  ack_sent: bool,
  sub_timeout_fired: bool,
  timeout_ignored: bool,
  sent: u64,
  dup_seq: bool,
  sent_after_terminal: bool,
  demand_seen: u64,
  demand_decreased: bool,
}

impl Probe {
  fn stage(&mut self) -> &mut SinkRefStage {
    self.stage.as_mut().expect("the run starts with initWith")
  }

  fn carry_out(&mut self, commands: Vec<StreamRefCommand>) {
    self.sent_after_terminal |= self.stopped.is_some() && !commands.is_empty();
    for command in commands {
      match command {
        | StreamRefCommand::SendToPartner(StreamRefMessage::SequencedOnNext { seq_nr }) => {
          self.dup_seq |= seq_nr != self.sent;
          self.sent += 1;
        },
        | StreamRefCommand::SendToPartner(StreamRefMessage::RemoteStreamCompleted { seq_nr }) => {
          self.final_signal = Some((UpstreamFinish::Completed, seq_nr));
        },
        | StreamRefCommand::SendToPartner(StreamRefMessage::RemoteStreamFailure) => {
          self.final_signal = Some((UpstreamFinish::Failed, self.sent));
        },
        | StreamRefCommand::SendToPartner(StreamRefMessage::Ack) => self.ack_sent = true,
        | StreamRefCommand::SendToPartner(StreamRefMessage::OnSubscribeHandshake)
        | StreamRefCommand::WatchPartner
        | StreamRefCommand::UnwatchPartner => {},
        | StreamRefCommand::Schedule(StreamRefTimer::SubscriptionTimeout) => self.sub_timer = true,
        | StreamRefCommand::CancelTimer(StreamRefTimer::SubscriptionTimeout) => self.sub_timer = false,
        | StreamRefCommand::Schedule(StreamRefTimer::TerminationDeadline) => self.term_timer = true,
        | StreamRefCommand::PullUpstream => self.pull_requested = true,
        | StreamRefCommand::CompleteStage => self.stop(1),
        | StreamRefCommand::FailStage => self.stop(2),
        | StreamRefCommand::CancelStage => self.stop(3),
        | other @ (StreamRefCommand::Schedule(_)
        | StreamRefCommand::CancelTimer(_)
        | StreamRefCommand::SendToPartner(StreamRefMessage::CumulativeDemand { .. })
        | StreamRefCommand::BufferElement
        | StreamRefCommand::PushDownstream) => {
          panic!("the sink stage never issues {other:?}")
        },
      }
    }
  }

  fn stop(&mut self, st: usize) {
    self.stopped = Some(st);
    self.sub_timer = false;
    self.term_timer = false;
  }

  fn demand(&mut self, value: u64) {
    let commands = self.stage().on_cumulative_demand(demand(value));
    self.carry_out(commands);
  }

  // The interpreter pushes only an element the stage pulled.
  fn push(&mut self) {
    if self.pull_requested {
      self.pull_requested = false;
      let commands = self.stage().on_push();
      self.carry_out(commands);
    }
  }

  // The defect actions drive the production call they corrupt; the replay
  // must then disagree with the defect's state.
  fn drive(&mut self, action: &str) {
    let (name, argument) = match action.split_once('(') {
      | Some((name, rest)) => (name, Some(rest.trim_end_matches(')'))),
      | None => (action, None),
    };
    match name {
      | "initWith" => {
        let (stage, commands) = SinkRefStage::start(argument == Some("false"));
        self.stage = Some(stage);
        self.carry_out(commands);
      },
      | "receiveDemand" => self.demand(argument.and_then(|d| d.parse().ok()).expect("demand argument")),
      | "upstreamPush" | "bugPushWithoutDemand" | "bugSeqNotAdvancedBeforeReentry" => self.push(),
      | "upstreamFinish" => {
        self.pull_requested = false;
        let finish = if argument == Some("true") { UpstreamFinish::Failed } else { UpstreamFinish::Completed };
        let commands = self.stage().on_upstream_finish(finish);
        self.carry_out(commands);
      },
      | "partnerCancel" | "bugCancelWithoutAck" => {
        self.partner_signalled = true;
        let commands = self.stage().on_remote_stream_completed();
        self.carry_out(commands);
      },
      | "partnerTerminates" | "bugTerminatedWithoutDeadline" => {
        self.partner_terminated = true;
        let commands = self.stage().on_partner_terminated();
        self.carry_out(commands);
      },
      | "termTimerFires" => {
        self.term_timer = false;
        let commands = self.stage().on_timer(StreamRefTimer::TerminationDeadline);
        self.carry_out(commands);
      },
      | "subTimerFires" | "bugIgnoreSubscriptionTimeout" => {
        self.sub_timer = false;
        let commands = self.stage().on_timer(StreamRefTimer::SubscriptionTimeout);
        if commands.contains(&StreamRefCommand::FailStage) {
          self.sub_timeout_fired = true;
        } else {
          self.timeout_ignored = true;
        }
        self.carry_out(commands);
      },
      | "lateMessageDropped" => {
        let stage = self.stage();
        let mut late = stage.on_cumulative_demand(demand(MAX_DEMAND));
        late.extend(stage.on_remote_stream_completed());
        late.extend(stage.on_partner_terminated());
        late.extend(stage.on_timer(StreamRefTimer::TerminationDeadline));
        late.extend(stage.on_timer(StreamRefTimer::SubscriptionTimeout));
        self.carry_out(late);
      },
      | "bugDemandOverwrite" => {
        let stale = self.stage().demand_received - 1;
        self.demand(stale);
      },
      | "bugDropPendingOutcome" | "bugKeepSubscriptionTimer" => {
        let commands = self.stage().connect();
        self.carry_out(commands);
      },
      | "bugStopOnLateDemand" => {
        let redelivered = self.stage().demand_received;
        self.demand(redelivered);
      },
      | "bugSendAfterTerminal" => {
        self.demand(1);
        self.push();
      },
      | other => panic!("unknown action {other}"),
    }
    let received = self.stage().demand_received;
    self.demand_decreased |= received < self.demand_seen;
    self.demand_seen = received;
  }

  fn observe(&self, index: usize) -> State {
    let stage = self.stage.as_ref().expect("the run starts with initWith");
    let (awaiting, final_seq) = match self.final_signal {
      | Some((finish, seq_nr)) => (outcome_code(Some(finish)), seq_nr),
      | None => (0, 0),
    };
    assert_eq!(stage.termination == SinkRefState::Stopped, self.stopped.is_some(), "step {index} st");
    let st = match stage.termination {
      | SinkRefState::Running | SinkRefState::WaitingForFinalSignal => {
        assert_eq!(stage.termination == SinkRefState::WaitingForFinalSignal, self.term_timer, "step {index} termTimer");
        assert_eq!(awaiting, 0, "step {index} awaiting");
        0
      },
      | SinkRefState::AwaitingPartnerTermination(finish) => {
        assert_eq!(outcome_code(Some(finish)), awaiting, "step {index} awaiting");
        0
      },
      | SinkRefState::Stopped => self.stopped.expect("a stopped stage reports how it stopped"),
    };
    State {
      st,
      partner_known: stage.partner_known,
      sub_timer: self.sub_timer,
      term_timer: self.term_timer,
      demand_recv: stage.demand_received,
      consumed: stage.demand_consumed,
      pulled: stage.pulled,
      up_closed: stage.upstream_closed,
      pending_outcome: outcome_code(stage.completed_before_connect),
      awaiting,
      final_sent: self.final_signal.is_some(),
      final_seq,
      partner_terminated: self.partner_terminated,
      partner_signalled: self.partner_signalled,
      ack_sent: self.ack_sent,
      sub_timeout_fired: self.sub_timeout_fired,
      demand_decreased: self.demand_decreased,
      dup_seq: self.dup_seq,
      sent_after_terminal: self.sent_after_terminal,
      timeout_ignored: self.timeout_ignored,
    }
  }
}

fn replay(rows: &[Row]) -> Option<(usize, State)> {
  let mut probe = Probe::default();
  for (index, row) in rows.iter().enumerate() {
    probe.drive(&row.action);
    let actual = probe.observe(index);
    if actual != row.k {
      return Some((index, actual));
    }
  }
  None
}

#[test]
fn replays_stream_ref_sink_stage() {
  let traces: Traces = serde_json::from_str(include_str!("../../../tests/stream_ref_sink_stage_traces.json")).unwrap();
  assert_eq!(traces.len(), 8);
  for (name, rows) in traces {
    if let Some((index, actual)) = replay(&rows) {
      assert_eq!(actual, rows[index].k, "{name} step {index} {}", rows[index].action);
    }
  }
}

#[test]
fn rejects_stream_ref_sink_stage_defects() {
  let traces: Traces =
    serde_json::from_str(include_str!("../../../tests/stream_ref_sink_stage_defects_traces.json")).unwrap();
  assert_eq!(traces.len(), 10);
  for (run, action, index) in [
    ("bugPushWithoutDemandTest", "bugPushWithoutDemand", 1),
    ("bugDemandOverwriteTest", "bugDemandOverwrite", 2),
    ("bugSeqNotAdvancedBeforeReentryTest", "bugSeqNotAdvancedBeforeReentry", 2),
    ("bugDropPendingOutcomeTest", "bugDropPendingOutcome", 2),
    ("bugStopOnLateDemandTest", "bugStopOnLateDemand", 3),
    ("bugTerminatedWithoutDeadlineTest", "bugTerminatedWithoutDeadline", 1),
    ("bugKeepSubscriptionTimerTest", "bugKeepSubscriptionTimer", 1),
    ("bugIgnoreSubscriptionTimeoutTest", "bugIgnoreSubscriptionTimeout", 1),
    ("bugCancelWithoutAckTest", "bugCancelWithoutAck", 1),
    ("bugSendAfterTerminalTest", "bugSendAfterTerminal", 2),
  ] {
    let rows = &traces[run];
    let (first, actual) = replay(rows).expect("mutant survived");
    assert_eq!(first, index, "{run}");
    assert_eq!(rows[first].action, action);
    let mut corrected = rows[first].k.clone();
    match action {
      | "bugPushWithoutDemand" => corrected.consumed = 0,
      | "bugDemandOverwrite" => {
        corrected.demand_recv = 3;
        corrected.demand_decreased = false;
      },
      | "bugSeqNotAdvancedBeforeReentry" => {
        corrected.consumed = 1;
        corrected.dup_seq = false;
      },
      | "bugDropPendingOutcome" => {
        corrected.final_sent = true;
        corrected.awaiting = 1;
      },
      | "bugStopOnLateDemand" => corrected.st = 0,
      | "bugTerminatedWithoutDeadline" => corrected.term_timer = true,
      | "bugKeepSubscriptionTimer" => corrected.sub_timer = false,
      | "bugIgnoreSubscriptionTimeout" => {
        corrected.st = 2;
        corrected.sub_timeout_fired = true;
        corrected.timeout_ignored = false;
      },
      | "bugCancelWithoutAck" => corrected.ack_sent = true,
      | "bugSendAfterTerminal" => {
        corrected.consumed = 0;
        corrected.demand_recv = 0;
        corrected.sent_after_terminal = false;
      },
      | other => panic!("unknown defect {other}"),
    }
    assert_eq!(actual, corrected, "{run}");
  }
}

// The spec has no field for the handshake, the watch or the Ack's recipient,
// so these command sequences pin them (SinkRefImpl.scala:138-161,209-227,305-337).
#[test]
fn connecting_sends_the_handshake_then_replays_a_pending_outcome() {
  let (_, commands) = SinkRefStage::start(true);
  assert_eq!(commands, [HANDSHAKE, CANCEL_SUBSCRIPTION_TIMEOUT, StreamRefCommand::WatchPartner]);

  let (mut stage, commands) = SinkRefStage::start(false);
  assert_eq!(commands, [StreamRefCommand::Schedule(StreamRefTimer::SubscriptionTimeout)]);
  assert_eq!(
    stage.on_cumulative_demand(demand(2)),
    [HANDSHAKE, CANCEL_SUBSCRIPTION_TIMEOUT, StreamRefCommand::WatchPartner, StreamRefCommand::PullUpstream,]
  );

  let (mut stage, _) = SinkRefStage::start(false);
  assert_eq!(stage.on_upstream_finish(UpstreamFinish::Failed), []);
  assert_eq!(
    stage.on_cumulative_demand(demand(1)),
    [
      HANDSHAKE,
      CANCEL_SUBSCRIPTION_TIMEOUT,
      StreamRefCommand::WatchPartner,
      StreamRefCommand::SendToPartner(StreamRefMessage::RemoteStreamFailure),
    ]
  );
}

#[test]
fn cancel_before_connect_acks_and_cancels_the_stage() {
  let (mut stage, _) = SinkRefStage::start(false);
  assert_eq!(
    stage.on_remote_stream_completed(),
    [
      StreamRefCommand::UnwatchPartner,
      StreamRefCommand::CancelStage,
      StreamRefCommand::SendToPartner(StreamRefMessage::Ack),
    ]
  );
  assert_eq!(stage.on_cumulative_demand(demand(1)), []);
}
