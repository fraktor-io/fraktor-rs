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

//! `StreamTestKit.assertAllStagesStopped` (`StreamTestKit.scala:38-96` in
//! `stream-testkit/src/main/scala/org/apache/pekko/stream/testkit/scaladsl`) and the per-test
//! check of `StreamSpec` (`StreamSpec.scala:46-73`).

use std::{
  thread,
  time::{Duration, Instant},
};

use fraktor_stream_kernel::kernel::{
  materializer::StreamMaterializer,
  stage_actor::{StreamSupervisor, StreamSupervisorCommand, StreamSupervisorReply},
};

use super::time_factor::dilated;

/// `pekko.stream.testkit.all-stages-stopped-timeout`.
const ALL_STAGES_STOPPED_TIMEOUT: Duration = Duration::from_secs(5);
/// `pekko.test.single-expect-default`, the longest wait for `StoppedChildren`.
const SINGLE_EXPECT_DEFAULT: Duration = Duration::from_secs(3);
/// Interval between two checks, as `awaitAssert` polls every 100 ms.
const POLL_INTERVAL: Duration = Duration::from_millis(100);

/// Stream test assertions (`org.apache.pekko.stream.testkit.scaladsl.StreamTestKit`).
pub struct StreamTestKit;

impl StreamTestKit {
  /// Stops every stream that `materializer` still runs, runs `block`, and then checks that no stage
  /// of `block` is left over within `all-stages-stopped-timeout` (5 seconds), scaled by
  /// `FRAKTOR_TEST_TIME_FACTOR`.
  ///
  /// The streams that ran before end abruptly, so start the streams to check in `block`. The
  /// materializer is not shut down: it runs new streams in `block` and after it.
  ///
  /// A stage is left over while the supervisor of `materializer` has a child actor. A publisher that
  /// is connected with a subscriber directly keeps no actor, so it is neither stopped nor checked. A
  /// materializer without a supervisor runs no stage, so this only runs `block` for it.
  ///
  /// # Panics
  ///
  /// Panics if a child is still left over when the timeout elapses, if the supervisor does not
  /// answer, as after [`StreamMaterializer::shutdown`], or if `block` panics.
  pub fn assert_all_stages_stopped<R>(materializer: &StreamMaterializer, block: impl FnOnce() -> R) -> R {
    Self::assert_all_stages_stopped_within(materializer, ALL_STAGES_STOPPED_TIMEOUT, block)
  }

  /// [`Self::assert_all_stages_stopped`] with `timeout` (scaled by `FRAKTOR_TEST_TIME_FACTOR`) in
  /// place of `all-stages-stopped-timeout`.
  ///
  /// # Panics
  ///
  /// Panics if a child is still left over when the timeout elapses, if the supervisor does not
  /// answer, as after [`StreamMaterializer::shutdown`], or if `block` panics.
  pub fn assert_all_stages_stopped_within<R>(
    materializer: &StreamMaterializer,
    timeout: Duration,
    block: impl FnOnce() -> R,
  ) -> R {
    let Some(supervisor) = materializer.supervisor() else {
      return block();
    };
    Self::stop_all_children(supervisor);
    let result = block();
    Self::assert_no_children(supervisor, dilated(timeout));
    result
  }

  /// Waits until `supervisor` has told its children to stop. They stop on their own dispatchers, some
  /// of them after this returns (`stopAllChildren`, `StreamTestKit.scala:67-71`).
  fn stop_all_children(supervisor: &StreamSupervisor) {
    let max = dilated(SINGLE_EXPECT_DEFAULT);
    match Self::ask(supervisor, StreamSupervisorCommand::StopChildren, max) {
      | Ok(StreamSupervisorReply::StoppedChildren) => {},
      | Ok(other) => panic!("expected StoppedChildren, found {other:?}"),
      | Err(cause) => panic!("the stream supervisor did not answer StopChildren: {cause}"),
    }
  }

  /// Asks for the children of `supervisor` until none is left (`assertNoChildren`,
  /// `StreamTestKit.scala:74-96`), as often as `awaitAssert` does (`TestKit.scala:329-358`). When
  /// `timeout` cuts the last question short, the failure is the one of the question before it.
  fn assert_no_children(supervisor: &StreamSupervisor, timeout: Duration) {
    let start = Instant::now();
    let mut before = None;
    loop {
      let remaining = timeout.saturating_sub(start.elapsed());
      let Err(message) = Self::no_children(supervisor, remaining) else {
        return;
      };
      let message = before.filter(|_| start.elapsed() >= timeout).unwrap_or(message);
      let pause = remaining.min(POLL_INTERVAL);
      assert!(start.elapsed().saturating_add(pause) < timeout, "{message}");
      before = Some(message);
      thread::sleep(pause);
    }
  }

  fn no_children(supervisor: &StreamSupervisor, max: Duration) -> Result<(), String> {
    match Self::ask(supervisor, StreamSupervisorCommand::GetChildren, max) {
      | Ok(StreamSupervisorReply::Children(children)) if children.is_empty() => Ok(()),
      | Ok(StreamSupervisorReply::Children(children)) => {
        let children: Vec<String> = children.iter().map(ToString::to_string).collect();
        Err(format!("expected no StreamSupervisor children, but got [{}]", children.join(", ")))
      },
      | Ok(other) => Err(format!("expected Children, found {other:?}")),
      | Err(cause) => Err(format!("the stream supervisor did not answer GetChildren: {cause}")),
    }
  }

  /// Sends `question` and waits for the answer. In a system that nobody else drives, the wait drives it.
  fn ask(
    supervisor: &StreamSupervisor,
    question: StreamSupervisorCommand,
    max: Duration,
  ) -> Result<StreamSupervisorReply, String> {
    let answer = supervisor.actor_ref().ask(question).try_await_result(max).map_err(|error| error.to_string())?;
    answer.downcast_ref::<StreamSupervisorReply>().cloned().ok_or_else(|| format!("unexpected answer {answer:?}"))
  }
}
