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

//! Replays `stream_ref_source_stage.qnt` through [`SourceRefStage`]. The probe
//! is the interpreter, the partner, the timers and death watch: it holds the
//! received elements, pushes on the stage's command and hands the stage one
//! message at a time.

use core::num::NonZeroUsize;
use std::{collections::BTreeMap, string::String, vec::Vec};

use serde::Deserialize;

use crate::kernel::stream_ref::{
  DownstreamFinish, SourceRefStage, SourceRefState, StreamRefCommand, StreamRefMessage, StreamRefTimer,
};

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct State {
  st: usize,
  exp_seq: u64,
  partner_sent: u64,
  cum_demand: u64,
  remaining: i64,
  buf_used: usize,
  out_avail: bool,
  emitted: usize,
  dropped: usize,
  holding: bool,
  sub_timer: bool,
  term_timer: bool,
  cancel_timer: bool,
  redelivery_timer: bool,
  watching: bool,
  partner_final: bool,
  partner_dead: bool,
  down_cancelled: bool,
  cancel_sent: bool,
  cancel_with_failure: bool,
  gap_accepted: bool,
  sub_timeout_failed_running: bool,
  timeout_ignored: bool,
  emitted_while_cancelling: bool,
  impostor_accepted: bool,
  applied_after_terminal: bool,
  reentered: bool,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  #[serde(flatten)]
  s: State,
}
type Traces = BTreeMap<String, Vec<Row>>;

fn capacity() -> NonZeroUsize {
  NonZeroUsize::new(2).expect("the spec's CAP is 2")
}

fn state_code(state: SourceRefState, stopped: Option<usize>) -> usize {
  match state {
    | SourceRefState::AwaitingPartner => 0,
    | SourceRefState::AwaitingSubscription => 1,
    | SourceRefState::Running => 2,
    | SourceRefState::WaitingForCancelAck => 3,
    | SourceRefState::UpstreamCompleted => 4,
    | SourceRefState::UpstreamTerminated => 5,
    | SourceRefState::Stopped => stopped.expect("a stopped stage reports how it stopped"),
  }
}

#[derive(Default)]
struct Probe {
  stage: Option<SourceRefStage>,
  stopped: Option<usize>,
  holding: bool,
  queued: usize,
  emitted: usize,
  dropped: usize,
  cum_demand: u64,
  partner_sent: u64,
  sub_timer: bool,
  term_timer: bool,
  cancel_timer: bool,
  redelivery_timer: bool,
  watching: bool,
  partner_final: bool,
  partner_dead: bool,
  down_cancelled: bool,
  cancel_sent: bool,
  cancel_with_failure: bool,
  gap_accepted: bool,
  sub_timeout_failed_running: bool,
  timeout_ignored: bool,
  emitted_while_cancelling: bool,
  impostor_accepted: bool,
  applied_after_terminal: bool,
}

impl Probe {
  fn stage(&mut self) -> &mut SourceRefStage {
    self.stage.as_mut().expect("the run starts with initWith")
  }

  fn timer(&mut self, timer: StreamRefTimer) -> &mut bool {
    match timer {
      | StreamRefTimer::SubscriptionTimeout => &mut self.sub_timer,
      | StreamRefTimer::DemandRedelivery => &mut self.redelivery_timer,
      | StreamRefTimer::CancellationDeadline => &mut self.cancel_timer,
      | StreamRefTimer::TerminationDeadline => &mut self.term_timer,
    }
  }

  fn carry_out(&mut self, commands: Vec<StreamRefCommand>) {
    self.applied_after_terminal |= self.stopped.is_some() && !commands.is_empty();
    let cancelling = self.stage().state == SourceRefState::WaitingForCancelAck;
    for command in commands {
      match command {
        | StreamRefCommand::SendToPartner(StreamRefMessage::CumulativeDemand { seq_nr }) => self.cum_demand = seq_nr,
        | StreamRefCommand::SendToPartner(
          StreamRefMessage::RemoteStreamCompleted { .. } | StreamRefMessage::RemoteStreamFailure,
        ) => self.cancel_sent = true,
        | StreamRefCommand::WatchPartner => self.watching = true,
        | StreamRefCommand::UnwatchPartner => self.watching = false,
        | StreamRefCommand::Schedule(timer) => *self.timer(timer) = true,
        | StreamRefCommand::CancelTimer(timer) => *self.timer(timer) = false,
        | StreamRefCommand::BufferElement => self.queued += 1,
        | StreamRefCommand::PushDownstream => {
          self.queued = self.queued.checked_sub(1).expect("the stage pushes only a held element");
          self.emitted += 1;
          self.emitted_while_cancelling |= cancelling;
        },
        | StreamRefCommand::CompleteStage => self.stopped = Some(6),
        | StreamRefCommand::FailStage => self.stopped = Some(7),
        | StreamRefCommand::CancelStage => self.stopped = Some(8),
        | other @ (StreamRefCommand::SendToPartner(_) | StreamRefCommand::PullUpstream) => {
          panic!("the source stage never issues {other:?}")
        },
      }
    }
  }

  // Nine defect actions drive the production call they corrupt, and the
  // replay must then disagree with the defect's state. Nested handling
  // cannot be driven: on_sequenced_on_next handles one element per
  // `&mut self` call, so the probe keeps the next element in the mailbox.
  fn drive(&mut self, action: &str) {
    let (name, argument) = match action.split_once('(') {
      | Some((name, rest)) => (name, Some(rest.trim_end_matches(')'))),
      | None => (action, None),
    };
    let commands = match name {
      | "initWith" => {
        let (stage, commands) = SourceRefStage::start(argument == Some("false"), capacity());
        self.stage = Some(stage);
        commands
      },
      | "downstreamPull" => self.stage().on_pull(),
      | "deliverHandshake" => self.stage().on_subscribe_handshake(),
      | "deliverElement" => {
        let seq_nr = self.partner_sent;
        self.partner_sent += 1;
        match self.stage().accept_element(seq_nr) {
          | Ok(()) => {
            self.holding = true;
            Vec::new()
          },
          | Err(commands) => commands,
        }
      },
      | "completeElement" | "bugEmitWhileCancelling" => {
        self.holding = false;
        let commands = self.stage().receive_element();
        if !commands.contains(&StreamRefCommand::BufferElement) {
          self.dropped += 1;
        }
        commands
      },
      | "deliverSequenceGap" | "bugAcceptSequenceGap" => {
        let expecting = self.stage().expecting_seq_nr;
        let commands = self.stage().on_sequenced_on_next(expecting + 1);
        self.gap_accepted |= self.stage().expecting_seq_nr != expecting;
        commands
      },
      | "deliverRemoteCompleted" | "bugCompleteWithBufferedElements" => {
        self.partner_final = true;
        let seq_nr = self.partner_sent;
        self.stage().on_remote_stream_completed(seq_nr)
      },
      | "deliverRemoteFailure" => {
        self.partner_final = true;
        self.stage().on_remote_stream_failure()
      },
      | "deliverImpostor" | "bugAcceptImpostor" => {
        let commands = self.stage().on_unexpected_sender();
        self.impostor_accepted |= !commands.contains(&StreamRefCommand::FailStage);
        commands
      },
      | "deliverAck" => self.stage().on_ack(),
      | "deliverTerminated" | "bugTerminatedWithoutDeadline" => {
        self.partner_dead = true;
        self.stage().on_partner_terminated()
      },
      | "downstreamFinish" => {
        let failed = argument == Some("true");
        self.down_cancelled = true;
        self.cancel_with_failure = failed;
        let finish = if failed { DownstreamFinish::Failed } else { DownstreamFinish::Cancelled };
        self.stage().on_downstream_finish(finish)
      },
      | "subTimerFires" | "bugSubscriptionTimeoutFailsRunning" | "bugIgnoreSubscriptionTimeout" => {
        self.sub_timer = false;
        let subscribed =
          !matches!(self.stage().state, SourceRefState::AwaitingPartner | SourceRefState::AwaitingSubscription);
        let commands = self.stage().on_timer(StreamRefTimer::SubscriptionTimeout);
        let failed = commands.contains(&StreamRefCommand::FailStage);
        self.sub_timeout_failed_running |= subscribed && failed;
        self.timeout_ignored |= !subscribed && !failed;
        commands
      },
      | "redeliverDemand" => self.fire(StreamRefTimer::DemandRedelivery),
      | "termTimerFires" => self.fire(StreamRefTimer::TerminationDeadline),
      | "cancelTimerFires" => self.fire(StreamRefTimer::CancellationDeadline),
      | "lateMessageDropped" | "bugApplyAfterTerminal" => self.deliver_late(),
      | "bugDemandIgnoresBuffer" => self.stage().trigger_demand(),
      // The stage handles one message at a time: the next element waits in
      // the mailbox while one is held.
      | "bugReenterWhileHolding" => Vec::new(),
      | other => panic!("unknown action {other}"),
    };
    self.carry_out(commands);
    let buffered = self.stage().buffered;
    assert!(self.queued >= buffered, "the stage counts an element it never buffered");
    self.dropped += self.queued - buffered;
    self.queued = buffered;
  }

  fn fire(&mut self, timer: StreamRefTimer) -> Vec<StreamRefCommand> {
    *self.timer(timer) = false;
    self.stage().on_timer(timer)
  }

  fn deliver_late(&mut self) -> Vec<StreamRefCommand> {
    let stage = self.stage();
    let expecting = stage.expecting_seq_nr;
    let mut late = stage.on_subscribe_handshake();
    late.extend(stage.on_sequenced_on_next(expecting));
    late.extend(stage.on_pull());
    late.extend(stage.on_remote_stream_completed(expecting));
    late.extend(stage.on_remote_stream_failure());
    late.extend(stage.on_unexpected_sender());
    late.extend(stage.on_ack());
    late.extend(stage.on_partner_terminated());
    late.extend(stage.on_downstream_finish(DownstreamFinish::Cancelled));
    for timer in [
      StreamRefTimer::SubscriptionTimeout,
      StreamRefTimer::DemandRedelivery,
      StreamRefTimer::CancellationDeadline,
      StreamRefTimer::TerminationDeadline,
    ] {
      late.extend(stage.on_timer(timer));
    }
    late
  }

  fn observe(&self, index: usize) -> State {
    let stage = self.stage.as_ref().expect("the run starts with initWith");
    assert_eq!(stage.state == SourceRefState::Stopped, self.stopped.is_some(), "step {index} st");
    State {
      st: state_code(stage.state, self.stopped),
      exp_seq: stage.expecting_seq_nr,
      partner_sent: self.partner_sent,
      cum_demand: self.cum_demand,
      remaining: stage.remaining_requested,
      buf_used: stage.buffered,
      out_avail: stage.out_available,
      emitted: self.emitted,
      dropped: self.dropped,
      holding: self.holding,
      sub_timer: self.sub_timer,
      term_timer: self.term_timer,
      cancel_timer: self.cancel_timer,
      redelivery_timer: self.redelivery_timer,
      watching: self.watching,
      partner_final: self.partner_final,
      partner_dead: self.partner_dead,
      down_cancelled: self.down_cancelled,
      cancel_sent: self.cancel_sent,
      cancel_with_failure: self.cancel_with_failure,
      gap_accepted: self.gap_accepted,
      sub_timeout_failed_running: self.sub_timeout_failed_running,
      timeout_ignored: self.timeout_ignored,
      emitted_while_cancelling: self.emitted_while_cancelling,
      impostor_accepted: self.impostor_accepted,
      applied_after_terminal: self.applied_after_terminal,
      reentered: false,
    }
  }
}

fn replay(rows: &[Row]) -> Option<(usize, State)> {
  let mut probe = Probe::default();
  for (index, row) in rows.iter().enumerate() {
    probe.drive(&row.action);
    let actual = probe.observe(index);
    if actual != row.s {
      return Some((index, actual));
    }
  }
  None
}

#[test]
fn replays_stream_ref_source_stage() {
  let traces: Traces =
    serde_json::from_str(include_str!("../../../tests/stream_ref_source_stage_traces.json")).unwrap();
  assert_eq!(traces.len(), 12);
  for (name, rows) in traces {
    if let Some((index, actual)) = replay(&rows) {
      assert_eq!(actual, rows[index].s, "{name} step {index} {}", rows[index].action);
    }
  }
}

#[test]
fn rejects_stream_ref_source_stage_defects() {
  let traces: Traces =
    serde_json::from_str(include_str!("../../../tests/stream_ref_source_stage_defects_traces.json")).unwrap();
  assert_eq!(traces.len(), 10);
  for (run, action, index) in [
    ("bugAcceptSequenceGapTest", "bugAcceptSequenceGap", 2),
    ("bugDemandIgnoresBufferTest", "bugDemandIgnoresBuffer", 2),
    ("bugSubscriptionTimeoutFailsRunningTest", "bugSubscriptionTimeoutFailsRunning", 2),
    ("bugIgnoreSubscriptionTimeoutTest", "bugIgnoreSubscriptionTimeout", 1),
    ("bugEmitWhileCancellingTest", "bugEmitWhileCancelling", 4),
    ("bugCompleteWithBufferedElementsTest", "bugCompleteWithBufferedElements", 4),
    ("bugTerminatedWithoutDeadlineTest", "bugTerminatedWithoutDeadline", 2),
    ("bugAcceptImpostorTest", "bugAcceptImpostor", 2),
    ("bugApplyAfterTerminalTest", "bugApplyAfterTerminal", 2),
    ("bugReenterWhileHoldingTest", "bugReenterWhileHolding", 3),
  ] {
    let rows = &traces[run];
    let (first, actual) = replay(rows).expect("mutant survived");
    assert_eq!(first, index, "{run}");
    assert_eq!(rows[first].action, action);
    let mut corrected = rows[first].s.clone();
    match action {
      | "bugAcceptSequenceGap" => {
        corrected.st = 7;
        corrected.exp_seq = 0;
        corrected.gap_accepted = false;
      },
      | "bugDemandIgnoresBuffer" => {
        corrected.cum_demand = 2;
        corrected.remaining = 2;
      },
      | "bugSubscriptionTimeoutFailsRunning" => {
        corrected.st = 2;
        corrected.sub_timeout_failed_running = false;
      },
      | "bugIgnoreSubscriptionTimeout" => {
        corrected.st = 7;
        corrected.timeout_ignored = false;
      },
      | "bugEmitWhileCancelling" => {
        corrected.emitted = 0;
        corrected.dropped = 1;
        corrected.emitted_while_cancelling = false;
      },
      | "bugCompleteWithBufferedElements" => {
        corrected.st = 4;
        corrected.watching = false;
      },
      | "bugTerminatedWithoutDeadline" => corrected.term_timer = true,
      | "bugAcceptImpostor" => {
        corrected.st = 7;
        corrected.impostor_accepted = false;
      },
      | "bugApplyAfterTerminal" => {
        corrected.partner_sent = 0;
        corrected.emitted = 0;
        corrected.applied_after_terminal = false;
      },
      | "bugReenterWhileHolding" => {
        corrected.exp_seq = 1;
        corrected.partner_sent = 1;
        corrected.reentered = false;
      },
      | other => panic!("unknown defect {other}"),
    }
    assert_eq!(actual, corrected, "{run}");
  }
}

// The spec has no field for the element order, the demand value on the wire
// or an overflow, so these command sequences pin them
// (SourceRefImpl.scala:179-210,374-383,483-538).
#[test]
fn a_received_element_is_validated_buffered_and_pushed_in_one_call() {
  let (mut stage, commands) = SourceRefStage::start(true, capacity());
  assert_eq!(
    commands,
    [StreamRefCommand::WatchPartner, StreamRefCommand::Schedule(StreamRefTimer::SubscriptionTimeout)]
  );
  assert_eq!(
    stage.on_pull(),
    [
      StreamRefCommand::SendToPartner(StreamRefMessage::CumulativeDemand { seq_nr: 2 }),
      StreamRefCommand::Schedule(StreamRefTimer::DemandRedelivery),
    ]
  );
  assert_eq!(stage.on_sequenced_on_next(0), [StreamRefCommand::BufferElement, StreamRefCommand::PushDownstream]);
  assert_eq!(stage.on_sequenced_on_next(1), [StreamRefCommand::BufferElement]);
  assert_eq!(
    stage.on_timer(StreamRefTimer::DemandRedelivery),
    [
      StreamRefCommand::SendToPartner(StreamRefMessage::CumulativeDemand { seq_nr: 2 }),
      StreamRefCommand::Schedule(StreamRefTimer::DemandRedelivery),
    ]
  );
  assert_eq!(stage.on_sequenced_on_next(1), [StreamRefCommand::FailStage]);
}

#[test]
fn an_element_beyond_the_buffer_fails_the_stage() {
  let (mut stage, _) = SourceRefStage::start(false, capacity());
  stage.on_subscribe_handshake();
  assert_eq!(stage.on_sequenced_on_next(0), [StreamRefCommand::BufferElement]);
  assert_eq!(stage.on_sequenced_on_next(1), [StreamRefCommand::BufferElement]);
  assert_eq!(stage.on_sequenced_on_next(2), [StreamRefCommand::FailStage]);
  assert_eq!(stage.on_sequenced_on_next(3), []);
}
