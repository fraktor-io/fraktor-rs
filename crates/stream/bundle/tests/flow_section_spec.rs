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

//! Port of `stream-tests/.../scaladsl/FlowSectionSpec.scala` (#1888).
//!
//! "include name in toString" (`:69-76`) is not ported: it is `pending` upstream, and the ledger
//! excludes it.

use std::{
  sync::mpsc::{channel, Receiver, Sender},
  thread,
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, DispatcherAttribute},
  dsl::{Flow, Sink, Source},
  materializer::StreamMaterializer,
  stage::StageLogic,
  traversal::{MatValue, NotUsed, TraversalBuilder},
};

use crate::support::{started_system_with_dispatchers, TestTime};

const STREAM_DISPATCHER: &str = "pekko.test.stream-dispatcher";
const DISPATCHER1: &str = "my-dispatcher1";
const DISPATCHER2: &str = "my-dispatcher2";

/// The system of the spec (`FlowSectionSpec.scala:23-29`), whose streams run on `STREAM_DISPATCHER` by default.
fn start() -> (ActorSystem, StreamMaterializer) {
  let (system, mat) =
    started_system_with_dispatchers("FlowSectionSpec", &[STREAM_DISPATCHER, DISPATCHER1, DISPATCHER2]);
  (system, mat.with_attributes(Attributes::dispatcher(STREAM_DISPATCHER)))
}

/// `Flow[Int].map(sendThreadNameTo(probe))` (`FlowSectionSpec.scala:101-104`).
fn send_thread_name_to(probe: Sender<String>) -> Flow<i32, i32, NotUsed> {
  Flow::from_function(move |element| {
    probe.send(thread::current().name().unwrap_or_default().to_owned()).expect("the probe is alive");
    element
  })
}

fn expect_thread_of(probe: &Receiver<String>, dispatcher: &str) {
  let name = probe.recv_timeout(TestTime::dilated(Duration::from_secs(3))).expect("the name of a thread");
  assert!(name.contains(dispatcher), "{name} is no thread of {dispatcher}");
}

/// A flow can: have an op with a different dispatcher (`FlowSectionSpec.scala:35-41`).
#[test]
fn have_an_op_with_a_different_dispatcher() {
  let (_system, mat) = start();
  let (test_actor, names) = channel();
  let flow = send_thread_name_to(test_actor).with_attributes(Attributes::dispatcher(DISPATCHER1));

  Source::single(1).via(flow).to(Sink::ignore()).run(&mat).expect("the stream runs");

  expect_thread_of(&names, DISPATCHER1);
}

/// A flow can: have a nested flow with a different dispatcher (`FlowSectionSpec.scala:43-51`).
#[test]
fn have_a_nested_flow_with_a_different_dispatcher() {
  let (_system, mat) = start();
  let (test_actor, names) = channel();

  Source::single(1)
    .via(send_thread_name_to(test_actor).with_attributes(Attributes::dispatcher(DISPATCHER1)))
    .to(Sink::ignore())
    .run(&mat)
    .expect("the stream runs");

  expect_thread_of(&names, DISPATCHER1);
}

/// A flow can: have multiple levels of nesting (`FlowSectionSpec.scala:53-67`).
#[test]
fn have_multiple_levels_of_nesting() {
  let (_system, mat) = start();
  let (probe1, names1) = channel();
  let (probe2, names2) = channel();
  let flow1 = send_thread_name_to(probe1).with_attributes(Attributes::dispatcher(DISPATCHER1));
  let flow2 = flow1.via(send_thread_name_to(probe2)).with_attributes(Attributes::dispatcher(DISPATCHER2));

  Source::single(1).via(flow2).to(Sink::ignore()).run(&mat).expect("the stream runs");

  expect_thread_of(&names1, DISPATCHER1);
  expect_thread_of(&names2, DISPATCHER2);
}

/// A flow can: have an op section with a different dispatcher and name (`FlowSectionSpec.scala:78-99`).
#[test]
fn have_an_op_section_with_a_different_dispatcher_and_name() {
  let (_system, mat) = start();
  let (default_dispatcher, default_names) = channel();
  let (custom_dispatcher, custom_names) = channel();
  let f1 = send_thread_name_to(default_dispatcher);
  let f2 = send_thread_name_to(custom_dispatcher)
    .via(Flow::from_function(|element: i32| element))
    .with_attributes(Attributes::dispatcher(DISPATCHER1).and(&Attributes::name("separate-dispatcher")));

  Source::from_vec(vec![0, 1, 2]).via(f1).via(f2).run_with(&Sink::ignore(), &mat).expect("the stream runs");

  for _ in 0..3 {
    expect_thread_of(&default_names, STREAM_DISPATCHER);
    expect_thread_of(&custom_names, DISPATCHER1);
  }
}

#[test]
fn nested_sections_isolate_dispatcher_and_name_scopes() {
  let (_system, mat) = started_system_with_dispatchers("FlowSectionSpec", &["inner-disp", "outer-disp"]);

  let mut inner = TraversalBuilder::linear();
  inner.push_atomic(1, 0, 1, |ins, outs, cx| {
    let attrs = cx.inherited();
    let disp = attrs.get::<DispatcherAttribute>().unwrap().dispatcher().to_string();
    let name = attrs.name_lifted().unwrap_or_default();
    Ok((StageLogic::new(ins, outs), MatValue::new((disp, name))))
  });
  inner.set_attributes(Attributes::dispatcher("inner-disp").and(&Attributes::name("inner")));

  let mut outer = TraversalBuilder::linear();
  outer.import_steps(inner);
  outer.push_atomic(2, 1, 0, |ins, outs, cx| {
    let attrs = cx.inherited();
    let disp = attrs.get::<DispatcherAttribute>().unwrap().dispatcher().to_string();
    let name = attrs.name_lifted().unwrap_or_default();
    Ok((StageLogic::new(ins, outs), MatValue::new((disp, name))))
  });
  outer.add_keep_both();
  outer.set_attributes(Attributes::dispatcher("outer-disp").and(&Attributes::name("outer")));
  outer.complete().unwrap();

  let (left, right) =
    mat.materialize_traversal(&outer.build_traversal().unwrap()).unwrap().downcast::<(MatValue, MatValue)>().unwrap();
  assert_eq!(left.downcast::<(String, String)>().unwrap(), (String::from("inner-disp"), String::from("outer-inner")));
  assert_eq!(right.downcast::<(String, String)>().unwrap(), (String::from("outer-disp"), String::from("outer")));
}
