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
//!
//! Every case runs with `chasing = false` and `chasing = true`, as the loop at `GraphInterpreterPortsSpec.scala:27`
//! does. As in `PortTestSetup` (`GraphInterpreterSpecKit.scala:433-517`), chasing puts a stage that forwards every
//! signal between the two probes, and the chase limit is the default in both modes.
//!
//! The probes keep their stages going after the port has closed. Pekko lets a test use the ports of a stage that has
//! ended; here such a stage has no context any more, and without it the calls that Pekko rejects could not be made.

extern crate fraktor_actor;

use std::{
  error::Error,
  fmt,
  sync::{Arc, LazyLock, Mutex},
};

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_stream_kernel::kernel::{
  error::{NoMoreElementsNeededError, StreamError},
  interpreter::Connection,
  shape::{InletId, OutletId},
  stage::{InHandler, InOutHandler, StageContext, StageLogic},
};
use fraktor_stream_testkit::testkit::graph::{GraphInterpreterSpecKit, InterpreterTestEvent};

use Call::{Grab, Pull, Push};
use Flag::{InAvailable, InClosed, InPulled, OutAvailable, OutClosed};

const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const UPSTREAM: usize = 0;

/// `TE` (`Utils.scala:31`).
#[derive(Debug)]
struct Te(&'static str);

impl fmt::Display for Te {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.0)
  }
}

impl Error for Te {}

/// `TE("test")`. The ports hand it on, so the event holds this instance.
static TEST_EXCEPTION: LazyLock<StreamError> = LazyLock::new(|| StreamError::from_error(Te("test")));

/// `SubscriptionWithCancelException.NoMoreElementsNeeded`, which is one object.
static NO_MORE_ELEMENTS_NEEDED: LazyLock<StreamError> =
  LazyLock::new(|| StreamError::from_error(NoMoreElementsNeededError));

/// What `isAvailable`, `isClosed` and `hasBeenPulled` of the two ports answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Flag {
  OutAvailable,
  OutClosed,
  InAvailable,
  InPulled,
  InClosed,
}

/// A call that the port protocol may reject.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Call {
  Pull,
  Push,
  Grab,
}

/// How the upstream ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum End {
  Complete,
  Fail,
}

impl End {
  /// What the downstream sees of this end.
  fn event(self) -> InterpreterTestEvent {
    match self {
      | Self::Complete => InterpreterTestEvent::OnComplete("in".into()),
      | Self::Fail => InterpreterTestEvent::OnError("in".into(), TEST_EXCEPTION.clone()),
    }
  }
}

/// The marker of an element that arrived and is still in the port.
const UNGRABBED: &str = "ungrabbed";

fn on_next(element: &str) -> InterpreterTestEvent {
  InterpreterTestEvent::OnNext("in".into(), element.into())
}

fn request_one() -> InterpreterTestEvent {
  InterpreterTestEvent::RequestOne("out".into())
}

/// `Cancel(out, SubscriptionWithCancelException.NoMoreElementsNeeded)`.
fn cancelled() -> InterpreterTestEvent {
  InterpreterTestEvent::Cancel("out".into(), Some(NO_MORE_ELEMENTS_NEEDED.clone()))
}

/// `DownstreamPortProbe`, which leaves the element in the port (`GraphInterpreterSpecKit.scala:469-493`).
struct UngrabbedIn(Arc<Mutex<DropOneByOne<Vec<InterpreterTestEvent>>>>);

impl UngrabbedIn {
  fn probe(connection: usize, events: Arc<Mutex<DropOneByOne<Vec<InterpreterTestEvent>>>>) -> StageLogic {
    let mut logic = StageLogic::new(vec![connection], vec![]);
    logic.set_in_handler(0, Box::new(Self(events)));
    logic
  }

  fn record(&self, event: InterpreterTestEvent) {
    self.0.lock().unwrap().push(event);
  }
}

impl InHandler for UngrabbedIn {
  fn on_push(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.record(on_next(UNGRABBED));
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.record(End::Complete.event());
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.record(InterpreterTestEvent::OnError("in".into(), error));
    Ok(())
  }
}

/// `EventPropagateStage` (`GraphInterpreterSpecKit.scala:437-455`).
struct EventPropagate;

impl InOutHandler for EventPropagate {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<i32>(IN)?;
    cx.push(OUT, element).map_err(StreamError::from_protocol)
  }

  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(IN).map_err(StreamError::from_protocol)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.complete(OUT);
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    cx.fail(OUT, error);
    Ok(())
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    cx.cancel(IN, cause);
    Ok(())
  }
}

/// `PortTestSetup`.
struct Ports {
  kit: GraphInterpreterSpecKit,
  chasing: bool,
  downstream: usize,
}

impl Ports {
  fn new(chasing: bool) -> Self {
    Self::with_probes(chasing, true, UngrabbedIn::probe)
  }

  /// The same graph with a probe that grabs, so that the event has the element itself.
  fn grabbing(chasing: bool) -> Self {
    Self::with_probes(chasing, true, |connection, events| {
      GraphInterpreterSpecKit::downstream_probe::<i32>("in", connection, events)
    })
  }

  fn with_probes(
    chasing: bool,
    keep_going: bool,
    probe: impl FnOnce(usize, Arc<Mutex<DropOneByOne<Vec<InterpreterTestEvent>>>>) -> StageLogic,
  ) -> Self {
    let events = Arc::new(Mutex::new(DropOneByOne(Vec::new())));
    let mut stages = vec![GraphInterpreterSpecKit::upstream_probe("out", 0, events.clone())];
    if chasing {
      let mut propagate = StageLogic::new(vec![0], vec![1]);
      propagate.set_in_out_handler(Box::new(EventPropagate));
      stages.push(propagate);
    }
    let downstream = stages.len();
    stages.push(probe(downstream - 1, events.clone()));
    if keep_going {
      for stage in [UPSTREAM, downstream] {
        stages[stage].set_pre_start(|cx| {
          cx.set_keep_going(true);
          Ok(())
        });
      }
    }
    let connections = (0..downstream).map(|id| Connection::new(Some((id, 0)), Some((id + 1, 0)))).collect();
    Self { kit: GraphInterpreterSpecKit::new(stages, connections, events), chasing, downstream }
  }

  /// A port whose demand has reached the upstream: `in.pull(); stepAll(); clearEvents()`.
  fn pulled(chasing: bool) -> Self {
    let mut ports = Self::new(chasing);
    ports.pull();
    ports.step_all();
    ports.kit.clear_events();
    ports
  }

  fn on_stage<R>(&mut self, stage: usize, action: impl FnOnce(&mut StageContext<'_>) -> R) -> R {
    self.kit.interpreter_mut().with_stage_context(stage, action).expect("the probe keeps its stage going")
  }

  /// Whether the port accepted the call.
  fn accepts(&mut self, call: Call) -> bool {
    match call {
      | Pull => self.on_stage(self.downstream, |cx| cx.pull(IN)).is_ok(),
      | Push => self.on_stage(UPSTREAM, |cx| cx.push(OUT, 0_i32)).is_ok(),
      | Grab => self.on_stage(self.downstream, |cx| cx.grab::<i32>(IN)).is_ok(),
    }
  }

  #[track_caller]
  fn pull(&mut self) {
    assert!(self.accepts(Pull), "the pull was rejected, chasing = {}", self.chasing);
  }

  /// `out.push(0)`.
  #[track_caller]
  fn push(&mut self) {
    assert!(self.accepts(Push), "the push was rejected, chasing = {}", self.chasing);
  }

  /// `in.grab() should ===(0)`.
  #[track_caller]
  fn grab(&mut self) {
    let element = self.on_stage(self.downstream, |cx| cx.grab::<i32>(IN)).ok();
    assert_eq!(element, Some(0), "chasing = {}", self.chasing);
  }

  fn cancel(&mut self) {
    self.on_stage(self.downstream, |cx| cx.cancel(IN, Some(NO_MORE_ELEMENTS_NEEDED.clone())));
  }

  fn end(&mut self, end: End) {
    self.on_stage(UPSTREAM, |cx| match end {
      | End::Complete => cx.complete(OUT),
      | End::Fail => cx.fail(OUT, TEST_EXCEPTION.clone()),
    });
  }

  /// One event without the stage in between and two with it (`GraphInterpreterSpecKit.scala:458`).
  fn step(&mut self) {
    self.kit.interpreter_mut().execute(if self.chasing { 2 } else { 1 });
  }

  fn step_all(&mut self) {
    self.kit.step_all();
  }

  /// `lastEvents() should be(Set(expected))`.
  #[track_caller]
  fn expect_events(&mut self, expected: &[InterpreterTestEvent]) {
    assert_eq!(*self.kit.last_events(), expected, "chasing = {}", self.chasing);
  }

  /// Exactly the flags in `expected` hold.
  #[track_caller]
  fn expect_flags(&mut self, expected: &[Flag]) {
    let (out_available, out_closed) = self.on_stage(UPSTREAM, |cx| (cx.is_available_out(OUT), cx.is_closed_out(OUT)));
    let (in_available, in_pulled, in_closed) =
      self.on_stage(self.downstream, |cx| (cx.is_available_in(IN), cx.has_been_pulled(IN), cx.is_closed_in(IN)));
    let actual: Vec<Flag> = [
      (OutAvailable, out_available),
      (OutClosed, out_closed),
      (InAvailable, in_available),
      (InPulled, in_pulled),
      (InClosed, in_closed),
    ]
    .into_iter()
    .filter_map(|(flag, holds)| holds.then_some(flag))
    .collect();
    assert_eq!(actual, expected, "chasing = {}", self.chasing);
  }

  /// `an[IllegalArgumentException] should be thrownBy` for each of `calls`.
  #[track_caller]
  fn expect_rejected(&mut self, calls: &[Call]) {
    for &call in calls {
      assert!(!self.accepts(call), "{call:?} was accepted, chasing = {}", self.chasing);
    }
  }

  /// Both ends are closed, nothing is left, and every call is rejected.
  #[track_caller]
  fn expect_closed(&mut self) {
    self.expect_flags(&[OutClosed, InClosed]);
    self.expect_rejected(&[Pull, Push, Grab]);
  }

  /// "This should have no effect now".
  #[track_caller]
  fn expect_no_effect(&mut self, call: impl FnOnce(&mut Self)) {
    call(self);
    self.step_all();
    self.expect_events(&[]);
    self.expect_closed();
  }

  fn complete(&mut self) {
    self.end(End::Complete);
  }
}

fn in_both_modes(case: impl Fn(bool)) {
  for chasing in [false, true] {
    case(chasing);
  }
}

/// `GraphInterpreterPortsSpec.scala:29-96`.
#[test]
fn properly_transition_on_push_and_pull_both_chasing_modes() {
  in_both_modes(|chasing| {
    let mut ports = Ports::new(chasing);
    ports.expect_events(&[]);
    ports.expect_flags(&[]);
    ports.expect_rejected(&[Push, Grab]);

    ports.pull();
    ports.expect_events(&[]);
    ports.expect_flags(&[InPulled]);
    ports.expect_rejected(&[Pull, Push, Grab]);

    ports.step_all();
    ports.expect_events(&[request_one()]);
    ports.expect_flags(&[OutAvailable, InPulled]);
    ports.expect_rejected(&[Pull, Grab]);

    ports.push();
    ports.expect_events(&[]);
    ports.expect_flags(&[InPulled]);
    ports.expect_rejected(&[Pull, Push, Grab]);

    ports.step_all();
    ports.expect_events(&[on_next(UNGRABBED)]);
    ports.expect_flags(&[InAvailable]);
    ports.expect_rejected(&[Push]);

    ports.grab();
    ports.expect_events(&[]);
    ports.expect_flags(&[]);
    ports.expect_rejected(&[Push, Grab]);
  });
}

/// `GraphInterpreterPortsSpec.scala:98-110`.
#[test]
fn drop_ungrabbed_element_on_pull_both_chasing_modes() {
  in_both_modes(|chasing| {
    let mut ports = Ports::new(chasing);
    ports.pull();
    ports.step();
    ports.kit.clear_events();
    ports.push();
    ports.step();
    ports.expect_events(&[on_next(UNGRABBED)]);

    ports.pull();
    ports.expect_rejected(&[Grab]);

    expect_the_element_itself(chasing);
  });
}

/// The probe that does not grab cannot see the element, so another one checks `OnNext(in, 0)`.
#[track_caller]
fn expect_the_element_itself(chasing: bool) {
  let mut ports = Ports::grabbing(chasing);
  ports.pull();
  ports.step_all();
  ports.expect_events(&[request_one()]);
  ports.push();
  ports.step_all();
  ports.expect_events(&[on_next("0")]);
}

fn propagate_end_while_downstream_is_active(chasing: bool, end: End) {
  let mut ports = Ports::new(chasing);
  ports.expect_events(&[]);
  ports.expect_flags(&[]);

  ports.end(end);
  ports.expect_events(&[]);
  ports.expect_flags(&[OutClosed]);
  ports.expect_rejected(&[Push]);

  ports.step_all();
  ports.expect_events(&[end.event()]);
  ports.expect_closed();
  ports.expect_no_effect(Ports::cancel);
  ports.expect_no_effect(Ports::complete);
}

fn propagate_end_while_upstream_is_active(chasing: bool, end: End) {
  let mut ports = Ports::new(chasing);
  ports.pull();
  ports.step_all();
  ports.expect_events(&[request_one()]);
  ports.expect_flags(&[OutAvailable, InPulled]);

  ports.end(end);
  ports.expect_events(&[]);
  ports.expect_flags(&[OutClosed, InPulled]);
  ports.expect_rejected(&[Push]);

  ports.step_all();
  ports.expect_events(&[end.event()]);
  ports.expect_closed();
  ports.expect_no_effect(Ports::cancel);
  ports.expect_no_effect(Ports::complete);
}

fn propagate_end_while_pull_is_in_flight(chasing: bool, end: End) {
  let mut ports = Ports::new(chasing);
  ports.pull();
  ports.expect_events(&[]);
  ports.expect_flags(&[InPulled]);

  ports.end(end);
  ports.expect_events(&[]);
  ports.expect_flags(&[OutClosed, InPulled]);
  ports.expect_rejected(&[Push]);

  ports.step_all();
  ports.expect_events(&[end.event()]);
  ports.expect_closed();
  ports.expect_no_effect(Ports::cancel);
  ports.expect_no_effect(Ports::complete);
}

fn propagate_end_while_push_is_in_flight(chasing: bool, end: End) {
  let mut ports = Ports::pulled(chasing);
  ports.push();
  ports.expect_events(&[]);
  ports.expect_flags(&[InPulled]);

  ports.end(end);
  ports.expect_events(&[]);
  ports.expect_flags(&[OutClosed, InPulled]);
  ports.expect_rejected(&[Push]);

  ports.step();
  ports.expect_events(&[on_next(UNGRABBED)]);
  ports.expect_flags(&[OutClosed, InAvailable]);
  ports.expect_rejected(&[Push]);
  ports.grab();
  ports.expect_rejected(&[Grab]);

  ports.step();
  ports.expect_events(&[end.event()]);
  ports.expect_closed();
  ports.expect_no_effect(Ports::complete);
}

fn propagate_end_and_keep_ungrabbed_element(chasing: bool, end: End) {
  let mut ports = Ports::pulled(chasing);
  ports.push();
  ports.end(end);
  ports.step();
  ports.expect_events(&[on_next(UNGRABBED)]);
  ports.step();
  ports.expect_events(&[end.event()]);
  ports.expect_flags(&[OutClosed, InAvailable, InClosed]);
  ports.grab();
}

fn ignore_pull_while_ending(chasing: bool, end: End) {
  let mut ports = Ports::new(chasing);
  ports.end(end);
  ports.pull();
  // The pull is not enqueued, but the state already reports it.
  ports.expect_flags(&[OutClosed, InPulled]);

  ports.step_all();
  ports.expect_events(&[end.event()]);
  ports.expect_closed();
}

fn ignore_end_after_cancel(chasing: bool, end: End) {
  let mut ports = Ports::new(chasing);
  ports.cancel();
  ports.end(end);
  ports.step_all();
  ports.expect_events(&[]);
  ports.expect_closed();
}

fn ignore_cancel_after_end(chasing: bool, end: End) {
  let mut ports = Ports::new(chasing);
  ports.end(end);
  ports.cancel();
  ports.step_all();
  ports.expect_events(&[]);
  ports.expect_closed();
}

fn ignore_end_if_cancelled_while_in_flight(chasing: bool, end: End) {
  let mut ports = Ports::pulled(chasing);
  ports.push();
  ports.end(end);
  ports.cancel();
  ports.step_all();
  ports.expect_events(&[]);
  ports.expect_closed();
}

fn ignore_end_if_cancelled_after_on_push(chasing: bool, end: End) {
  let mut ports = Ports::pulled(chasing);
  ports.push();
  ports.end(end);
  ports.step();
  ports.expect_events(&[on_next(UNGRABBED)]);
  ports.expect_flags(&[OutClosed, InAvailable]);
  ports.expect_rejected(&[Push]);
  ports.grab();

  ports.cancel();
  ports.step_all();
  ports.expect_events(&[]);
  ports.expect_closed();
}

/// `GraphInterpreterPortsSpec.scala:112-167`.
#[test]
fn propagate_complete_while_downstream_is_active_both_chasing_modes() {
  in_both_modes(|chasing| propagate_end_while_downstream_is_active(chasing, End::Complete));
}

/// `GraphInterpreterPortsSpec.scala:169-228`.
#[test]
fn propagate_complete_while_upstream_is_active_both_chasing_modes() {
  in_both_modes(|chasing| propagate_end_while_upstream_is_active(chasing, End::Complete));
}

/// `GraphInterpreterPortsSpec.scala:230-287`.
#[test]
fn propagate_complete_while_pull_is_in_flight_both_chasing_modes() {
  in_both_modes(|chasing| propagate_end_while_pull_is_in_flight(chasing, End::Complete));
}

/// `GraphInterpreterPortsSpec.scala:289-349`.
#[test]
fn propagate_complete_while_push_is_in_flight_both_chasing_modes() {
  in_both_modes(|chasing| propagate_end_while_push_is_in_flight(chasing, End::Complete));
}

/// `GraphInterpreterPortsSpec.scala:351-371`.
#[test]
fn propagate_complete_while_push_is_in_flight_and_keep_ungrabbed_element_both_chasing_modes() {
  in_both_modes(|chasing| propagate_end_and_keep_ungrabbed_element(chasing, End::Complete));
}

/// `GraphInterpreterPortsSpec.scala:373-398`.
#[test]
fn propagate_complete_while_push_is_in_flight_and_pulled_after_the_push_both_chasing_modes() {
  in_both_modes(|chasing| {
    let mut ports = Ports::pulled(chasing);
    ports.push();
    ports.complete();
    ports.step();
    ports.expect_events(&[on_next(UNGRABBED)]);
    ports.grab();

    ports.pull();
    ports.step_all();
    ports.expect_events(&[End::Complete.event()]);
    ports.expect_closed();
  });
}

/// `GraphInterpreterPortsSpec.scala:400-417`.
#[test]
fn ignore_pull_while_completing_both_chasing_modes() {
  in_both_modes(|chasing| ignore_pull_while_ending(chasing, End::Complete));
}

/// Runs the pending cancellation, which nothing can change any more.
#[track_caller]
fn expect_the_cancellation_arrives(ports: &mut Ports) {
  ports.step_all();
  ports.expect_events(&[cancelled()]);
  ports.expect_closed();
  ports.expect_no_effect(Ports::complete);
  ports.expect_no_effect(Ports::cancel);
}

/// `GraphInterpreterPortsSpec.scala:419-475`.
#[test]
fn propagate_cancel_while_downstream_is_active_both_chasing_modes() {
  in_both_modes(|chasing| {
    let mut ports = Ports::new(chasing);
    ports.expect_events(&[]);
    ports.expect_flags(&[]);

    ports.cancel();
    ports.expect_events(&[]);
    ports.expect_flags(&[InClosed]);
    ports.expect_rejected(&[Pull, Grab]);
    expect_the_cancellation_arrives(&mut ports);
  });
}

/// `GraphInterpreterPortsSpec.scala:477-537`.
#[test]
fn propagate_cancel_while_upstream_is_active_both_chasing_modes() {
  in_both_modes(|chasing| {
    let mut ports = Ports::new(chasing);
    ports.pull();
    ports.step_all();
    ports.expect_events(&[request_one()]);
    ports.expect_flags(&[OutAvailable, InPulled]);

    ports.cancel();
    ports.expect_events(&[]);
    ports.expect_flags(&[OutAvailable, InClosed]);
    ports.expect_rejected(&[Pull, Grab]);
    expect_the_cancellation_arrives(&mut ports);
  });
}

/// `GraphInterpreterPortsSpec.scala:539-597`.
#[test]
fn propagate_cancel_while_pull_is_in_flight_both_chasing_modes() {
  in_both_modes(|chasing| {
    let mut ports = Ports::new(chasing);
    ports.pull();
    ports.expect_events(&[]);
    ports.expect_flags(&[InPulled]);

    ports.cancel();
    ports.expect_events(&[]);
    ports.expect_flags(&[InClosed]);
    ports.expect_rejected(&[Push, Grab]);
    expect_the_cancellation_arrives(&mut ports);
  });
}

/// `GraphInterpreterPortsSpec.scala:599-660`.
#[test]
fn propagate_cancel_while_push_is_in_flight_both_chasing_modes() {
  in_both_modes(|chasing| {
    let mut ports = Ports::pulled(chasing);
    ports.push();
    ports.expect_events(&[]);
    ports.expect_flags(&[InPulled]);

    ports.cancel();
    ports.expect_events(&[]);
    ports.expect_flags(&[InClosed]);
    ports.expect_rejected(&[Pull]);
    expect_the_cancellation_arrives(&mut ports);
  });
}

/// `GraphInterpreterPortsSpec.scala:662-683`.
#[test]
fn ignore_push_while_cancelling_both_chasing_modes() {
  in_both_modes(|chasing| {
    let mut ports = Ports::pulled(chasing);
    ports.cancel();
    ports.push();
    // Without the stage in between the push is not enqueued, but it has used up the demand of the outlet.
    ports.expect_flags(&[InClosed]);

    ports.step_all();
    ports.expect_events(&[cancelled()]);
    ports.expect_closed();
  });
}

/// `GraphInterpreterPortsSpec.scala:685-715`.
#[test]
fn clear_ungrabbed_element_even_when_cancelled_both_chasing_modes() {
  in_both_modes(|chasing| {
    let mut ports = Ports::pulled(chasing);
    ports.push();
    ports.step_all();
    ports.expect_events(&[on_next(UNGRABBED)]);

    ports.cancel();
    ports.expect_events(&[]);
    ports.expect_flags(&[InClosed]);
    ports.expect_rejected(&[Pull, Grab]);

    ports.step_all();
    ports.expect_events(&[cancelled()]);
    ports.expect_closed();

    expect_the_element_itself(chasing);
  });
}

/// `GraphInterpreterPortsSpec.scala:717-733`.
#[test]
fn ignore_any_completion_if_they_are_concurrent_cancel_first_both_chasing_modes() {
  in_both_modes(|chasing| ignore_end_after_cancel(chasing, End::Complete));
}

/// `GraphInterpreterPortsSpec.scala:735-751`.
#[test]
fn ignore_any_completion_if_they_are_concurrent_complete_first_both_chasing_modes() {
  in_both_modes(|chasing| ignore_cancel_after_end(chasing, End::Complete));
}

/// `GraphInterpreterPortsSpec.scala:753-774`.
#[test]
fn ignore_completion_from_a_push_complete_if_cancelled_while_in_flight_both_chasing_modes() {
  in_both_modes(|chasing| ignore_end_if_cancelled_while_in_flight(chasing, End::Complete));
}

/// `GraphInterpreterPortsSpec.scala:776-808`.
#[test]
fn ignore_completion_from_a_push_complete_if_cancelled_after_on_push_both_chasing_modes() {
  in_both_modes(|chasing| ignore_end_if_cancelled_after_on_push(chasing, End::Complete));
}

/// `GraphInterpreterPortsSpec.scala:810-816`.
#[test]
fn not_allow_to_grab_element_before_it_arrives_both_chasing_modes() {
  in_both_modes(|chasing| {
    let mut ports = Ports::pulled(chasing);
    ports.push();
    ports.expect_rejected(&[Grab]);
  });
}

/// `GraphInterpreterPortsSpec.scala:818-828`.
#[test]
fn not_allow_to_grab_element_if_already_cancelled_both_chasing_modes() {
  in_both_modes(|chasing| {
    let mut ports = Ports::pulled(chasing);
    ports.push();
    ports.cancel();
    ports.step_all();
    ports.expect_rejected(&[Grab]);
  });
}

/// `GraphInterpreterPortsSpec.scala:830-885`.
#[test]
fn propagate_failure_while_downstream_is_active_both_chasing_modes() {
  in_both_modes(|chasing| propagate_end_while_downstream_is_active(chasing, End::Fail));
}

/// `GraphInterpreterPortsSpec.scala:887-946`.
#[test]
fn propagate_failure_while_upstream_is_active_both_chasing_modes() {
  in_both_modes(|chasing| propagate_end_while_upstream_is_active(chasing, End::Fail));
}

/// `GraphInterpreterPortsSpec.scala:948-1005`.
#[test]
fn propagate_failure_while_pull_is_in_flight_both_chasing_modes() {
  in_both_modes(|chasing| propagate_end_while_pull_is_in_flight(chasing, End::Fail));
}

/// `GraphInterpreterPortsSpec.scala:1007-1067`.
#[test]
fn propagate_failure_while_push_is_in_flight_both_chasing_modes() {
  in_both_modes(|chasing| propagate_end_while_push_is_in_flight(chasing, End::Fail));
}

/// `GraphInterpreterPortsSpec.scala:1069-1089`.
#[test]
fn propagate_failure_while_push_is_in_flight_and_keep_ungrabbed_element_both_chasing_modes() {
  in_both_modes(|chasing| propagate_end_and_keep_ungrabbed_element(chasing, End::Fail));
}

/// `GraphInterpreterPortsSpec.scala:1091-1107`.
#[test]
fn ignore_pull_while_failing_both_chasing_modes() {
  in_both_modes(|chasing| ignore_pull_while_ending(chasing, End::Fail));
}

/// `GraphInterpreterPortsSpec.scala:1109-1125`.
#[test]
fn ignore_any_failure_completion_if_they_are_concurrent_cancel_first_both_chasing_modes() {
  in_both_modes(|chasing| ignore_end_after_cancel(chasing, End::Fail));
}

/// `GraphInterpreterPortsSpec.scala:1127-1143`.
#[test]
fn ignore_any_failure_completion_if_they_are_concurrent_complete_first_both_chasing_modes() {
  in_both_modes(|chasing| ignore_cancel_after_end(chasing, End::Fail));
}

/// `GraphInterpreterPortsSpec.scala:1145-1166`.
#[test]
fn ignore_failure_from_a_push_then_fail_if_cancelled_while_in_flight_both_chasing_modes() {
  in_both_modes(|chasing| ignore_end_if_cancelled_while_in_flight(chasing, End::Fail));
}

/// `GraphInterpreterPortsSpec.scala:1168-1200`.
#[test]
fn ignore_failure_from_a_push_then_fail_if_cancelled_after_on_push_both_chasing_modes() {
  in_both_modes(|chasing| ignore_end_if_cancelled_after_on_push(chasing, End::Fail));
}

/// `GraphInterpreter.scala:920-935` replaces the slot only while the outlet is open, so
/// `GraphStage.scala:832-852` still finds the element. No upstream case covers this order.
#[test]
fn keep_ungrabbed_element_when_cancelled_after_the_upstream_ended_both_chasing_modes() {
  for (chasing, end) in [(false, End::Complete), (true, End::Complete), (false, End::Fail), (true, End::Fail)] {
    let mut ports = Ports::pulled(chasing);
    ports.push();
    ports.end(end);
    ports.step();
    ports.expect_events(&[on_next(UNGRABBED)]);

    ports.cancel();
    ports.expect_flags(&[OutClosed, InAvailable, InClosed]);
    ports.grab();
    ports.expect_rejected(&[Pull, Grab]);
    ports.step_all();
    ports.expect_events(&[]);
  }
}

/// `GraphInterpreter.scala:813-816` keeps an element that has arrived when the stages of both ends have stopped. The
/// probes of this test end with their port, unlike those of the ported cases.
#[test]
fn keep_ungrabbed_element_after_both_stages_ended_both_chasing_modes() {
  for (chasing, end) in [(false, End::Complete), (true, End::Complete), (false, End::Fail), (true, End::Fail)] {
    let mut ports = Ports::with_probes(chasing, false, UngrabbedIn::probe);
    ports.pull();
    ports.step_all();
    ports.push();
    ports.end(end);
    ports.step_all();
    ports.expect_events(&[request_one(), on_next(UNGRABBED), end.event()]);

    let interpreter = ports.kit.interpreter();
    assert!(interpreter.is_completed(), "chasing = {chasing}, {end:?}");
    assert!(interpreter.connection(ports.downstream - 1).has_available_element(), "chasing = {chasing}, {end:?}");
  }
}
