// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2014-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Port of GraphWireTapSpec.scala (Pekko v2.0.0).

extern crate fraktor_actor;

use std::sync::{Arc, Mutex};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_stream_kernel::kernel::{
  graph_ops::{junction::WireTap, GraphDsl},
  stage::MaterializationEnv,
};
use fraktor_stream_testkit::testkit::graph::{
  GraphInterpreterSpecKit,
  InterpreterTestEvent::{self, OnComplete, OnNext},
};
use fraktor_stream_testkit::testkit::graph::{GraphSinkProbe, GraphVecSource};

const LIMIT: usize = 1000;

struct ProbedTap {
  kit: GraphInterpreterSpecKit,
  main: usize,
  tap: usize,
}

impl ProbedTap {
  fn new(count: i32) -> Self {
    let events = Arc::new(Mutex::new(DropOneByOne(Vec::new())));
    let mut b = GraphDsl::new();
    let source = b.add(GraphVecSource::new(1..=count));
    let junction = b.add(WireTap::new());
    let main = b.add(GraphSinkProbe::new("main", events.clone()));
    let tap = b.add(GraphSinkProbe::new("tap", events.clone()));
    b.connect(source, junction.inlet()).unwrap();
    b.connect(junction.out(0), main).unwrap();
    b.connect(junction.out(1), tap).unwrap();
    let (interpreter, _) = b.build_closed().unwrap().materialize(&MaterializationEnv::empty()).unwrap();
    Self { kit: GraphInterpreterSpecKit::from_interpreter(interpreter, events), main: main.stage(), tap: tap.stage() }
  }

  fn pull_main(&mut self) {
    self.kit.request_downstream(self.main, LIMIT);
  }

  fn pull_tap(&mut self) {
    self.kit.request_downstream(self.tap, LIMIT);
  }

  fn cancel_main(&mut self) {
    self.kit.cancel_downstream(self.main, None, LIMIT);
  }

  fn cancel_tap(&mut self) {
    self.kit.cancel_downstream(self.tap, None, LIMIT);
  }

  fn events(&mut self) -> DropOneByOne<Vec<InterpreterTestEvent>> {
    self.kit.last_events()
  }
}

fn next(label: &str, value: i32) -> InterpreterTestEvent {
  OnNext(label.into(), value.to_string())
}

#[test]
fn wire_tap_must_broadcast_to_the_tap() {
  let mut s = ProbedTap::new(2);
  s.pull_tap();
  assert!(s.events().is_empty());
  s.pull_main();
  let events = s.events();
  assert!(events.contains(&next("main", 1)));
  assert!(events.contains(&next("tap", 1)));
  s.pull_tap();
  s.pull_main();
  let events = s.events();
  assert!(events.contains(&next("main", 2)));
  assert!(events.contains(&next("tap", 2)));
  assert!(events.contains(&OnComplete("main".into())));
  assert!(events.contains(&OnComplete("tap".into())));
}

#[test]
fn wire_tap_keeps_only_the_latest_undemanded_element() {
  let mut s = ProbedTap::new(6);
  for value in 1..=3 {
    s.pull_main();
    assert_eq!(*s.events(), [next("main", value)]);
  }
  s.pull_tap();
  assert_eq!(*s.events(), [next("tap", 3)]);
  for value in 4..=6 {
    s.pull_tap();
    s.pull_main();
    let events = s.events();
    assert!(events.contains(&next("main", value)));
    assert!(events.contains(&next("tap", value)));
    if value == 6 {
      assert!(events.contains(&OnComplete("main".into())));
      assert!(events.contains(&OnComplete("tap".into())));
    }
  }
}

#[test]
fn wire_tap_must_cancel_if_main_sink_cancels() {
  let mut s = ProbedTap::new(6);
  s.pull_tap();
  s.cancel_main();
  assert_eq!(*s.events(), [OnComplete("tap".into())]);
}

#[test]
fn wire_tap_must_continue_if_tap_sink_cancels() {
  let mut s = ProbedTap::new(6);
  s.cancel_tap();
  for value in 1..=6 {
    s.pull_main();
    let events = s.events();
    assert_eq!(events.first(), Some(&next("main", value)));
    if value < 6 {
      assert_eq!(events.len(), 1);
    } else {
      assert_eq!(events[1..], [OnComplete("main".into())]);
    }
  }
}
