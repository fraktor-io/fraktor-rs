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

//! Port of `stream-tests/.../impl/fusing/GraphInterpreterPortsSpec.scala` (#1886).

extern crate fraktor_actor;

use std::sync::{Arc, Mutex};

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  interpreter::Connection,
  shape::{InletId, OutletId},
};
use fraktor_stream_testkit::testkit::graph::{GraphInterpreterSpecKit, InterpreterTestEvent};

fn port_setup(chasing: bool) -> GraphInterpreterSpecKit {
  let events = Arc::new(Mutex::new(Vec::new()));
  let out = GraphInterpreterSpecKit::upstream_probe("out", 0, events.clone());
  let in_probe = GraphInterpreterSpecKit::downstream_probe::<i32>("in", 0, events.clone());
  let mut kit = GraphInterpreterSpecKit::uninitialized(
    vec![out, in_probe],
    vec![Connection::new(Some((0, 0)), Some((1, 0)))],
    events,
  )
  .with_chase_limit(if chasing { 16 } else { 0 });
  kit.init();
  kit
}

#[test]
fn properly_transition_on_push_and_pull_both_chasing_modes() {
  for chasing in [false, true] {
    let mut kit = port_setup(chasing);
    assert!(kit.last_events().is_empty());
    let push_err = kit.interpreter_mut().with_stage_context(0, |cx| cx.push(OutletId::new(0), 0_i32)).unwrap();
    assert!(push_err.is_err() && format!("{push_err:?}").contains("CannotPushWithoutPull"));
    assert!(kit.interpreter_mut().with_stage_context(1, |cx| cx.grab::<i32>(InletId::new(0))).unwrap().is_err());

    kit.interpreter_mut().with_stage_context(1, |cx| cx.pull(InletId::new(0))).unwrap().unwrap();
    assert!(kit.interpreter_mut().with_stage_context(1, |cx| cx.has_been_pulled(InletId::new(0))).unwrap());
    let pull_err = kit.interpreter_mut().with_stage_context(1, |cx| cx.pull(InletId::new(0))).unwrap();
    assert!(pull_err.is_err() && format!("{pull_err:?}").contains("CannotPullTwice"));

    kit.step_all();
    assert_eq!(kit.last_events(), vec![InterpreterTestEvent::RequestOne(String::from("out"))]);
    assert!(kit.interpreter_mut().with_stage_context(0, |cx| cx.is_available_out(OutletId::new(0))).unwrap());

    kit.interpreter_mut().with_stage_context(0, |cx| cx.push(OutletId::new(0), 0_i32)).unwrap().unwrap();
    assert!(!kit.interpreter_mut().with_stage_context(0, |cx| cx.is_available_out(OutletId::new(0))).unwrap());
    kit.step_all();
    assert_eq!(kit.last_events(), vec![InterpreterTestEvent::OnNext(String::from("in"), String::from("0"))]);
  }
}

#[test]
fn drop_ungrabbed_element_on_pull_both_chasing_modes() {
  for chasing in [false, true] {
    let mut kit = port_setup(chasing);
    kit.interpreter_mut().with_stage_context(1, |cx| cx.pull(InletId::new(0))).unwrap().unwrap();
    kit.step();
    kit.clear_events();
    kit.interpreter_mut().with_stage_context(0, |cx| cx.push(OutletId::new(0), 5_i32)).unwrap().unwrap();
    kit.step();
    assert_eq!(kit.last_events(), vec![InterpreterTestEvent::OnNext(String::from("in"), String::from("5"))]);
    kit.interpreter_mut().with_stage_context(1, |cx| cx.pull(InletId::new(0))).unwrap().unwrap();
    assert!(kit.interpreter_mut().with_stage_context(1, |cx| cx.grab::<i32>(InletId::new(0))).unwrap().is_err());
  }
}

#[test]
fn propagate_complete_fail_and_cancel_in_both_chasing_modes() {
  for chasing in [false, true] {
    // Complete while downstream active
    let mut kit = port_setup(chasing);
    kit.complete_upstream(0, 16);
    assert_eq!(kit.last_events(), vec![InterpreterTestEvent::OnComplete(String::from("in"))]);
    assert!(kit.interpreter().is_completed());

    // Fail after pending push delivers element before error
    let mut kit2 = port_setup(chasing);
    kit2.request_downstream(1, 16);
    kit2.clear_events();
    kit2.interpreter_mut().with_stage_context(0, |cx| {
      cx.push(OutletId::new(0), 9_i32).unwrap();
      cx.fail(OutletId::new(0), StreamError::from_message("boom"));
    });
    kit2.step_all();
    assert_eq!(
      kit2.last_events(),
      vec![
        InterpreterTestEvent::OnNext(String::from("in"), String::from("9")),
        InterpreterTestEvent::OnError(String::from("in"), String::from("boom")),
      ]
    );

    // Cancel after pending push suppresses onPush and delivers Cancel
    let mut kit3 = port_setup(chasing);
    kit3.request_downstream(1, 16);
    kit3.clear_events();
    kit3.interpreter_mut().with_stage_context(0, |cx| cx.push(OutletId::new(0), 10_i32).unwrap());
    kit3.interpreter_mut().with_stage_context(1, |cx| cx.cancel(InletId::new(0), None));
    kit3.step_all();
    assert_eq!(kit3.last_events(), vec![InterpreterTestEvent::Cancel(String::from("out"), None)]);
  }
}
