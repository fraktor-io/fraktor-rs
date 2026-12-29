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

//! Port of `stream-tests/.../scaladsl/FlowDispatcherSpec.scala` (#2789).

extern crate fraktor_actor;

use std::thread;

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  dsl::{Flow, Source},
};
use fraktor_stream_testkit::testkit::TestSink;

use super::stream_system::StreamSystem;

const CUSTOM: &str = "my-dispatcher";

fn thread_name() -> String {
  thread::current().name().unwrap_or_default().to_owned()
}

/// `testDispatcher` (`FlowDispatcherSpec.scala:30-42`): `map` runs on a thread of `dispatcher`.
fn test_dispatcher(mat: &StreamSystem, dispatcher: &str) {
  let names = Source::from_vec(vec![1, 2, 3]).via(Flow::from_function(|_: i32| thread_name()));
  let probe = names.run_with(&TestSink::probe(), mat).expect("the stream runs");
  for name in probe.request(3).expect_next_n(3) {
    assert!(name.contains(dispatcher), "{name} is no thread of {dispatcher}");
  }
}

/// `FlowDispatcherSpec.scala:45`.
#[test]
fn flow_uses_the_default_dispatcher() {
  test_dispatcher(&StreamSystem::with_dispatchers(Attributes::none(), &[CUSTOM]), "default-dispatcher");
}

/// `FlowDispatcherSpec.scala:47`.
#[test]
fn flow_uses_the_custom_dispatcher_of_the_materializer() {
  test_dispatcher(&StreamSystem::with_dispatchers(Attributes::dispatcher(CUSTOM), &[CUSTOM]), CUSTOM);
}

/// A dispatcher on one flow gives this flow an island that runs there (`Attributes.scala:86-92`).
#[test]
fn a_dispatcher_attribute_moves_only_its_flow() {
  let moved = Flow::from_function(|_: i32| vec![thread_name()]).with_attributes(Attributes::dispatcher(CUSTOM));
  let stayed = Flow::from_function(|names: Vec<String>| [names, vec![thread_name()]].concat());
  let source = Source::single(1).via(moved).via(stayed);

  let mat = StreamSystem::with_dispatchers(Attributes::none(), &[CUSTOM]);
  let names = source.run_with(&TestSink::probe(), &mat).expect("the stream runs").request(1).expect_next_n(1).remove(0);
  assert!(names[0].contains(CUSTOM), "{names:?}");
  assert!(names[1].contains("default-dispatcher"), "{names:?}");

  let refused = source.run_with(&TestSink::probe(), &StreamSystem::start()).map(drop).expect_err("unknown dispatcher");
  assert!(refused.to_string().contains(CUSTOM), "{refused}");
}
