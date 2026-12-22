// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of `stream-tests/.../snapshot/MaterializerStateSpec.scala` (#1888, GAP-SAI-002 #1900).

extern crate fraktor_actor;

use fraktor_stream_kernel::kernel::{
  dsl::Source,
  interpreter::ConnectionSnapshotState,
  materializer::{InterpreterSnapshot, LogicSnapshot, MaterializerState, StreamMaterializer, StreamSnapshot},
};
use fraktor_stream_testkit::testkit::TestSink;

#[test]
fn stream_snapshots_capture_running_uninitialized_and_stopped_logics() {
  let mat = StreamMaterializer::defaults();
  assert!(MaterializerState::stream_snapshots(&mat).is_empty());

  let running = InterpreterSnapshot::Running {
    logics: vec![LogicSnapshot::new(0, "source", false), LogicSnapshot::new(1, "sink", true)],
    connections: vec![ConnectionSnapshotState::ShouldPull],
    stopped_logics: vec![LogicSnapshot::new(1, "sink", true)],
  };
  let uninit = InterpreterSnapshot::Uninitialized { logics: vec![LogicSnapshot::new(0, "subflow", false)] };
  let id = mat.register_stream_snapshot(StreamSnapshot::new("test-stream", vec![running], vec![uninit]));

  let snaps = MaterializerState::stream_snapshots(&mat);
  assert_eq!(snaps.len(), 1);
  assert_eq!(snaps[0].stream_name(), "test-stream");
  assert_eq!(snaps[0].active_interpreters().len(), 1);
  assert_eq!(snaps[0].new_interpreters().len(), 1);

  mat.unregister_stream_snapshot(id);
  assert!(MaterializerState::stream_snapshots(&mat).is_empty());
}

#[test]
fn stream_snapshots_track_live_materialized_source_until_completion() {
  let mat = StreamMaterializer::defaults();
  assert!(MaterializerState::stream_snapshots(&mat).is_empty());

  let probe = Source::single(7).run_with(&TestSink::probe(), &mat);
  probe.expect_subscription();
  assert_eq!(MaterializerState::stream_snapshots(&mat).len(), 1);

  probe.request(1);
  probe.expect_next(7);
  probe.expect_complete();
  assert!(MaterializerState::stream_snapshots(&mat).is_empty());
}
