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

//! Transitions that no `stream_ref_pairing.qnt` run reaches.

use crate::kernel::stream_ref::{DownstreamFinish, SourceRefState, StreamRefCommand, StreamRefMessage, StreamRefTimer};

#[test]
fn terminated_partner_arms_the_termination_deadline_then_fails() {
  // SourceRefImpl.scala:333-348 and 385-395
  let mut state = SourceRefState::Running;
  assert_eq!(state.on_partner_terminated(), [StreamRefCommand::Schedule(StreamRefTimer::TerminationDeadline)]);
  assert_eq!(state, SourceRefState::UpstreamTerminated);
  assert_eq!(state.on_timer(StreamRefTimer::TerminationDeadline), [StreamRefCommand::FailStage]);
  assert_eq!(state, SourceRefState::Stopped);
}

#[test]
fn completion_with_buffered_elements_completes_on_downstream_cancel() {
  // SourceRefImpl.scala:288-296 and 435-445
  let mut state = SourceRefState::Running;
  assert_eq!(state.on_remote_stream_completed(2), [StreamRefCommand::UnwatchPartner]);
  assert_eq!(state, SourceRefState::UpstreamCompleted);
  assert_eq!(state.on_downstream_finish(5, 2, DownstreamFinish::Cancelled), [StreamRefCommand::CompleteStage]);
  assert_eq!(state, SourceRefState::Stopped);
}

#[test]
fn downstream_cancel_after_partner_terminated_drains_the_buffer_first() {
  // SourceRefImpl.scala:452-458
  let mut state = SourceRefState::UpstreamTerminated;
  assert_eq!(state.on_downstream_finish(0, 1, DownstreamFinish::Cancelled), []);
  assert_eq!(state, SourceRefState::UpstreamTerminated);
  assert_eq!(state.on_downstream_finish(0, 0, DownstreamFinish::Cancelled), [StreamRefCommand::FailStage]);
}

#[test]
fn protocol_violations_fail_the_stage() {
  // SourceRefImpl.scala:329-330 and 447-450
  let mut ack_while_running = SourceRefState::Running;
  assert_eq!(ack_while_running.on_ack(), [StreamRefCommand::FailStage]);
  let mut cancel_twice = SourceRefState::Running;
  assert_eq!(
    cancel_twice.on_downstream_finish(3, 0, DownstreamFinish::Cancelled),
    [
      StreamRefCommand::UnwatchPartner,
      StreamRefCommand::SendToPartner(StreamRefMessage::RemoteStreamCompleted { seq_nr: 3 }),
      StreamRefCommand::Schedule(StreamRefTimer::CancellationDeadline),
    ]
  );
  assert_eq!(cancel_twice.on_downstream_finish(3, 0, DownstreamFinish::Cancelled), [StreamRefCommand::FailStage]);
  let mut stopped = SourceRefState::Stopped;
  assert_eq!(stopped.on_ack(), []);
}

#[test]
fn a_downstream_failure_is_sent_as_a_failure_and_fails_a_completed_stage() {
  // SourceRefImpl.scala:435-445 and 461-470
  let mut running = SourceRefState::Running;
  assert_eq!(
    running.on_downstream_finish(4, 0, DownstreamFinish::Failed),
    [
      StreamRefCommand::UnwatchPartner,
      StreamRefCommand::SendToPartner(StreamRefMessage::RemoteStreamFailure),
      StreamRefCommand::Schedule(StreamRefTimer::CancellationDeadline),
    ]
  );
  let mut completed = SourceRefState::UpstreamCompleted;
  assert_eq!(completed.on_downstream_finish(4, 1, DownstreamFinish::Failed), [StreamRefCommand::FailStage]);
}
