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

//! Pekko's `GraphTwoStreamsSetup` on a `GraphDsl` junction (#1891).

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_stream_kernel::kernel::{
  graph_ops::GraphDsl,
  shape::{Inlet, Outlet},
  stage::MaterializationEnv,
};

use super::{GraphInterpreterSpecKit, GraphSinkProbe, GraphTwoStreamsPublisher, InterpreterTestEvent};

/// Runs two upstreams into a junction whose output goes to the `subscriber` sink probe
/// (`GraphTwoStreamsSetup.scala:30-50`).
pub struct GraphTwoStreamsSetup {
  kit: GraphInterpreterSpecKit,
  subscriber: usize,
}

impl GraphTwoStreamsSetup {
  /// Label of the downstream probe.
  pub const SUBSCRIBER: &'static str = "subscriber";

  /// Builds `left` and `right` into the junction that `fixture` adds, and runs it.
  ///
  /// # Panics
  ///
  /// Panics when the junction graph cannot be wired or built.
  #[must_use]
  pub fn new(
    left: GraphTwoStreamsPublisher,
    right: GraphTwoStreamsPublisher,
    fixture: impl FnOnce(&mut GraphDsl) -> (Inlet<i32>, Inlet<i32>, Outlet<i32>),
  ) -> Self {
    let log = Arc::new(Mutex::new(DropOneByOne(Vec::new())));
    let mut b = GraphDsl::new();
    let (left_in, right_in, out) = fixture(&mut b);
    let left_out = left.add_to(&mut b);
    let right_out = right.add_to(&mut b);
    let subscriber = b.add(GraphSinkProbe::<i32>::new(Self::SUBSCRIBER, log.clone()));
    b.connect(left_out, left_in).expect("wire left");
    b.connect(right_out, right_in).expect("wire right");
    b.connect(out, subscriber).expect("wire subscriber");
    let closed = b.build_closed().expect("closed two-stream graph");
    let (interpreter, _) = closed.materialize(&MaterializationEnv::empty()).expect("materialize two-stream graph");
    let mut kit = GraphInterpreterSpecKit::from_interpreter(interpreter, log);
    kit.step_all();
    Self { kit, subscriber: subscriber.stage() }
  }

  /// Requests one element and returns the events recorded since the previous call.
  pub fn request(&mut self) -> DropOneByOne<Vec<InterpreterTestEvent>> {
    if self.kit.interpreter().stage(self.subscriber).is_finalized() {
      return self.kit.last_events();
    }
    self.kit.request_downstream(self.subscriber, 100_000);
    self.kit.last_events()
  }

  /// Returns the events recorded since the previous call.
  pub fn events(&mut self) -> DropOneByOne<Vec<InterpreterTestEvent>> {
    self.kit.step_all();
    self.kit.last_events()
  }

  /// Requests up to `n` elements one at a time and returns every event recorded meanwhile.
  pub fn request_n(&mut self, n: usize) -> DropOneByOne<Vec<InterpreterTestEvent>> {
    let mut events = self.events();
    for _ in 0..n {
      events.extend(self.request());
    }
    events
  }
}
