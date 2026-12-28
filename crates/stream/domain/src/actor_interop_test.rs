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

use super::{
  AckGate, AckGateAdmission, ActorRefElementDecision, ActorRefMessageClass, AskReplyOutcome, BackpressureSinkBuffer,
  CompletionStrategyKind, DrainingCompletion, SinkAckStep, StageActorDispatch, TellOutcome, TerminalSignal,
  TerminatedRouting, WatchedStageKind,
};
use crate::buffering::OverflowStrategyKind;

const STRATEGIES: [OverflowStrategyKind; 5] = [
  OverflowStrategyKind::DropHead,
  OverflowStrategyKind::DropTail,
  OverflowStrategyKind::DropBuffer,
  OverflowStrategyKind::Backpressure,
  OverflowStrategyKind::Fail,
];

#[test]
fn failure_matcher_wins_over_completion_matcher() {
  assert_eq!(
    ActorRefMessageClass::classify(true, Some(CompletionStrategyKind::Draining)),
    ActorRefMessageClass::Failure
  );
  assert_eq!(
    ActorRefMessageClass::classify(false, Some(CompletionStrategyKind::Immediately)),
    ActorRefMessageClass::CompleteImmediately
  );
  assert_eq!(ActorRefMessageClass::classify(false, None), ActorRefMessageClass::Element);
}

#[test]
fn element_decision_keeps_buffer_within_max() {
  for strategy in STRATEGIES {
    for max in 0..4_u32 {
      for used in 0..=max {
        for completing in [false, true] {
          for available in [false, true] {
            let decision = ActorRefElementDecision::decide(max, used, completing, available, strategy);
            assert!(decision.buffer_len_after(used) <= max, "{decision:?} max {max} used {used}");
            if completing || max == 0 {
              assert_ne!(decision, ActorRefElementDecision::Enqueue);
            }
            if matches!(strategy, OverflowStrategyKind::Fail | OverflowStrategyKind::Backpressure) {
              assert_eq!(decision.dropped_from_buffer(used), 0);
            }
          }
        }
      }
    }
  }
}

#[test]
fn full_buffer_follows_strategy() {
  let decide = |strategy| ActorRefElementDecision::decide(2, 2, false, true, strategy);
  assert_eq!(decide(OverflowStrategyKind::DropHead), ActorRefElementDecision::DropHeadAndEnqueue);
  assert_eq!(decide(OverflowStrategyKind::Fail), ActorRefElementDecision::FailOverflow);
  assert_eq!(decide(OverflowStrategyKind::Backpressure), ActorRefElementDecision::FailBackpressureUnsupported);
  assert!(decide(OverflowStrategyKind::Fail).fails_stage());
  assert_eq!(
    ActorRefElementDecision::decide(0, 0, false, false, OverflowStrategyKind::Fail),
    ActorRefElementDecision::DropWithoutDemand
  );
}

#[test]
fn draining_completes_only_when_empty() {
  assert!(DrainingCompletion::completes(true, 0));
  assert!(!DrainingCompletion::completes(true, 1));
  assert!(!DrainingCompletion::completes(false, 0));
}

#[test]
fn ack_gate_overruns_on_second_element_and_acks_only_with_push() {
  assert_eq!(AckGate::Empty.admit(), AckGateAdmission::Accepted);
  assert_eq!(AckGate::Pending.admit(), AckGateAdmission::Overrun);
  let waiting = AckGate::Pending.try_push(false, true);
  assert!(!waiting.push_and_ack && !waiting.complete && waiting.gate == AckGate::Pending);
  let pushed = AckGate::Pending.try_push(true, true);
  assert!(pushed.push_and_ack && pushed.complete && pushed.gate == AckGate::Empty);
  assert!(!AckGate::Empty.try_push(true, false).push_and_ack);
}

#[test]
fn backpressure_sink_buffer_rules() {
  assert!(BackpressureSinkBuffer::validate(0).is_none());
  let buffer = BackpressureSinkBuffer::validate(2).expect("positive");
  let step = buffer.on_push(1, true);
  assert!(step.send_head && step.pull);
  assert!(!buffer.on_push(2, false).pull);
  assert_eq!(buffer.on_ack(0, false), SinkAckStep::AwaitElement);
  assert_eq!(buffer.on_ack(0, true), SinkAckStep::Finish);
  assert_eq!(buffer.on_ack(2, false), SinkAckStep::SendHead { repull: true });
  assert_eq!(buffer.on_ack(2, true), SinkAckStep::SendHead { repull: false });
  assert!(BackpressureSinkBuffer::finishes_on_upstream_finish(0));
}

#[test]
fn terminal_signal_is_sent_at_most_once() {
  let mut signal = TerminalSignal::new();
  assert!(signal.abrupt_on_post_stop());
  signal.signal();
  assert!(!signal.abrupt_on_post_stop());
}

#[test]
fn stage_actor_dispatch_elects_one_drain_and_stops_for_good() {
  assert_eq!(StageActorDispatch::Idle.tell_outcome(false), TellOutcome::QueuedAndScheduleDrain);
  assert_eq!(StageActorDispatch::Scheduled.tell_outcome(false), TellOutcome::Queued);
  assert_eq!(StageActorDispatch::Stopped.tell_outcome(false), TellOutcome::Dropped);
  assert_eq!(StageActorDispatch::Idle.tell_outcome(true), TellOutcome::Dropped);
  for state in [StageActorDispatch::Idle, StageActorDispatch::Scheduled, StageActorDispatch::Stopped] {
    assert_ne!(state.after_drain(false, false), StageActorDispatch::Idle);
    assert_eq!(state.after_drain(true, true), StageActorDispatch::Stopped);
  }
  assert_eq!(StageActorDispatch::Stopped.after_drain(true, false), StageActorDispatch::Stopped);
  assert_eq!(TerminatedRouting::route(false), TerminatedRouting::Drop);
}

#[test]
fn ask_reply_outcome_and_watched_stage_kind() {
  assert_eq!(AskReplyOutcome::classify(false, false, true), AskReplyOutcome::Reply);
  assert_eq!(AskReplyOutcome::classify(false, false, false), AskReplyOutcome::WrongType);
  assert_eq!(AskReplyOutcome::classify(true, false, true), AskReplyOutcome::Failure);
  assert_eq!(AskReplyOutcome::classify(false, true, true), AskReplyOutcome::Timeout);
  assert!(AskReplyOutcome::Failure.fails_fast(true));
  assert!(AskReplyOutcome::Timeout.fails_fast(true));
  assert!(!AskReplyOutcome::WrongType.fails_fast(true));
  assert!(!AskReplyOutcome::Failure.skips_on_head(true));
  assert!(AskReplyOutcome::WrongType.skips_on_head(false));
  assert_eq!(WatchedStageKind::for_ask(true), WatchedStageKind::Ask);
  assert_eq!(WatchedStageKind::for_ask(false), WatchedStageKind::Watch);
  assert_eq!(WatchedStageKind::Watch.renamed_for_ask(), WatchedStageKind::Ask);
  assert!(WatchedStageKind::Ask.is_ask());
}
