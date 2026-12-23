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
  stage::{InHandler, StageContext, StageLogic},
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

/// Records signals like `DownstreamPortProbe`, which leaves the element on its inlet.
struct UngrabbedIn(Arc<Mutex<Vec<InterpreterTestEvent>>>);

impl InHandler for UngrabbedIn {
  fn on_push(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().unwrap().push(InterpreterTestEvent::OnNext(String::from("in"), String::from("ungrabbed")));
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().unwrap().push(InterpreterTestEvent::OnComplete(String::from("in")));
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.0.lock().unwrap().push(InterpreterTestEvent::OnError(String::from("in"), error.to_string()));
    Ok(())
  }
}

fn pulled_port(chasing: bool) -> GraphInterpreterSpecKit {
  let events = Arc::new(Mutex::new(Vec::new()));
  let out = GraphInterpreterSpecKit::upstream_probe("out", 0, events.clone());
  let mut downstream = StageLogic::new(vec![0], vec![]);
  downstream.set_in_handler(0, Box::new(UngrabbedIn(events.clone())));
  let mut kit = GraphInterpreterSpecKit::uninitialized(
    vec![out, downstream],
    vec![Connection::new(Some((0, 0)), Some((1, 0)))],
    events,
  )
  .with_chase_limit(if chasing { 16 } else { 0 });
  kit.init();
  kit.request_downstream(1, 16);
  kit.clear_events();
  kit
}

fn push(kit: &mut GraphInterpreterSpecKit, element: i32) -> Result<(), String> {
  kit
    .interpreter_mut()
    .with_stage_context(0, |cx| cx.push(OutletId::new(0), element))
    .expect("the upstream runs")
    .map_err(|error| format!("{error:?}"))
}

/// Cancels the inlet and returns what the downstream can still grab in the same call.
fn cancel_then_grab(kit: &mut GraphInterpreterSpecKit) -> Option<i32> {
  kit
    .interpreter_mut()
    .with_stage_context(1, |cx| {
      cx.cancel(InletId::new(0), None);
      assert!(cx.is_closed_in(InletId::new(0)));
      let available = cx.is_available_in(InletId::new(0));
      let element = cx.grab::<i32>(InletId::new(0)).ok();
      assert_eq!(available, element.is_some());
      assert!(!cx.is_available_in(InletId::new(0)));
      assert!(!cx.has_been_pulled(InletId::new(0)));
      assert!(cx.pull(InletId::new(0)).is_err());
      assert!(cx.grab::<i32>(InletId::new(0)).is_err());
      element
    })
    .expect("the downstream runs")
}

/// Both ends are closed and nothing is left. A stage without an open port has ended, so it gets no
/// context to pull, push or grab with. Pekko lets the test try and throws instead.
fn assert_released(kit: &mut GraphInterpreterSpecKit, chasing: bool) {
  let port = kit.interpreter().port_state(0);
  assert!(port.in_closed && port.out_closed, "chasing = {chasing}");
  assert!(!kit.interpreter().connection(0).has_any_payload(), "chasing = {chasing}");
  for stage in [0, 1] {
    assert!(kit.interpreter_mut().with_stage_context(stage, |_| ()).is_none(), "stage {stage}, chasing = {chasing}");
  }
}

/// `GraphInterpreterPortsSpec.scala:662-683`.
#[test]
fn ignore_push_while_cancelling_both_chasing_modes() {
  for chasing in [false, true] {
    let mut kit = pulled_port(chasing);

    assert_eq!(cancel_then_grab(&mut kit), None);
    assert_eq!(push(&mut kit, 0), Ok(()));
    // The push is not enqueued, but it has used up the demand of the outlet.
    let available = kit.interpreter_mut().with_stage_context(0, |cx| cx.is_available_out(OutletId::new(0)));
    assert_eq!(available, Some(false), "chasing = {chasing}");
    assert_eq!(push(&mut kit, 0), Err(String::from("CannotPushWithoutPull")), "chasing = {chasing}");

    kit.step_all();
    assert_eq!(kit.last_events(), vec![InterpreterTestEvent::Cancel(String::from("out"), None)]);
    assert_released(&mut kit, chasing);
  }
}

/// `GraphInterpreterPortsSpec.scala:685-715`.
#[test]
fn clear_ungrabbed_element_even_when_cancelled_both_chasing_modes() {
  for chasing in [false, true] {
    let mut kit = pulled_port(chasing);
    assert_eq!(push(&mut kit, 0), Ok(()));
    kit.step_all();
    assert_eq!(kit.last_events(), vec![InterpreterTestEvent::OnNext(String::from("in"), String::from("ungrabbed"))]);

    assert_eq!(cancel_then_grab(&mut kit), None, "chasing = {chasing}");
    assert_eq!(kit.last_events(), vec![]);
    let outlet = kit
      .interpreter_mut()
      .with_stage_context(0, |cx| (cx.is_available_out(OutletId::new(0)), cx.is_closed_out(OutletId::new(0))));
    assert_eq!(outlet, Some((false, false)), "chasing = {chasing}");

    kit.step_all();
    assert_eq!(kit.last_events(), vec![InterpreterTestEvent::Cancel(String::from("out"), None)]);
    assert_released(&mut kit, chasing);
  }
}

/// `GraphInterpreterPortsSpec.scala:753-774` and `:1145-1166`.
#[test]
fn ignore_the_end_of_a_pushed_element_if_cancelled_while_in_flight_both_chasing_modes() {
  for (chasing, fails) in [(false, false), (true, false), (false, true), (true, true)] {
    let mut kit = pulled_port(chasing);
    assert_eq!(push(&mut kit, 0), Ok(()));
    end_upstream(&mut kit, fails);
    assert_eq!(cancel_then_grab(&mut kit), None, "chasing = {chasing}, fails = {fails}");
    kit.step_all();
    assert!(kit.last_events().is_empty(), "chasing = {chasing}, fails = {fails}");
    assert!(!kit.interpreter().connection(0).has_any_payload(), "chasing = {chasing}, fails = {fails}");
  }
}

fn end_upstream(kit: &mut GraphInterpreterSpecKit, fails: bool) {
  kit
    .interpreter_mut()
    .with_stage_context(0, |cx| match fails {
      | true => cx.fail(OutletId::new(0), StreamError::from_message("test")),
      | false => cx.complete(OutletId::new(0)),
    })
    .expect("the upstream runs");
}

/// `GraphInterpreter.scala:920-935` replaces the slot only while the outlet is open, so
/// `GraphStage.scala:832-852` still finds the element. No upstream case covers this order.
#[test]
fn keep_ungrabbed_element_when_cancelled_after_the_upstream_ended_both_chasing_modes() {
  for (chasing, fails) in [(false, false), (true, false), (false, true), (true, true)] {
    let mut kit = pulled_port(chasing);
    assert_eq!(push(&mut kit, 7), Ok(()));
    end_upstream(&mut kit, fails);
    kit.step();
    assert_eq!(kit.last_events(), vec![InterpreterTestEvent::OnNext(String::from("in"), String::from("ungrabbed"))]);

    assert_eq!(cancel_then_grab(&mut kit), Some(7), "chasing = {chasing}, fails = {fails}");
    kit.step_all();
    assert!(kit.last_events().is_empty(), "chasing = {chasing}, fails = {fails}");
  }
}
