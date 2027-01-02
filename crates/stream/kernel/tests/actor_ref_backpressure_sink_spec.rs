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

//! Port of `stream-tests/.../scaladsl/ActorRefBackpressureSinkSpec.scala` (#1898).

extern crate fraktor_actor;

#[allow(dead_code, reason = "the actor interop tests share these helpers, and each test uses a part of them")]
mod support {
  mod actor_probe;
  mod actor_stream_probe;
  mod test_system;
  mod test_time;

  pub(super) use actor_probe::ActorProbe;
  pub(super) use actor_stream_probe::ActorStreamProbe;
  pub(super) use test_system::TestSystem;
  pub(super) use test_time::TestTime;
}

use std::{
  any::Any,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex, PoisonError,
  },
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, actor_system::ActorSystem, supervision::ActorError, Actor, ActorContext, Props},
  message::Message,
};
use fraktor_stream_kernel::kernel::{
  actor_interop::ActorRefBackpressureSink,
  attributes::Attributes,
  error::{AbruptStageTerminationError, StreamError},
  stage_actor::StreamSupervisor,
};
use support::{ActorProbe, ActorStreamProbe, TestSystem, TestTime};

const INIT_MESSAGE: &str = "start";
const COMPLETE_MESSAGE: &str = "done";
const FAIL_MESSAGE: &str = "failed";
const ACK_MESSAGE: &str = "ack";

// ActorRefBackpressureSinkSpec.scala:33-44 — acks the init message and each element, forwards them.
struct Fw {
  target: ActorRef,
}

impl Actor for Fw {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message == INIT_MESSAGE || message.is::<i32>() {
      context.sender().tell(ACK_MESSAGE, context.self_ref());
    }
    self.target.forward(message, context);
    Ok(())
  }
}

#[derive(Clone, Debug, PartialEq)]
struct TriggerAckMessage;

// ActorRefBackpressureSinkSpec.scala:48-59 — acks only when triggered.
struct Fw2 {
  target: ActorRef,
  actor_ref: Option<ActorRef>,
}

impl Actor for Fw2 {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<TriggerAckMessage>() {
      if let Some(actor_ref) = &self.actor_ref {
        actor_ref.tell(ACK_MESSAGE, context.self_ref());
      }
    } else {
      self.actor_ref = Some(context.sender());
      self.target.forward(message, context);
    }
    Ok(())
  }
}

fn sink<T: Clone + Send + Sync + 'static>(
  target: ActorRef,
  ack: Option<&'static str>,
) -> Box<ActorRefBackpressureSink<T>> {
  Box::new(ActorRefBackpressureSink::new(
    target,
    |_self_ref: &ActorRef, element: T| Message::new(element),
    |_self_ref: &ActorRef| Message::new(INIT_MESSAGE),
    ack,
    Message::new(COMPLETE_MESSAGE),
    |_error: StreamError| Message::new(FAIL_MESSAGE),
  ))
}

struct World {
  system: ActorSystem,
  supervisor: StreamSupervisor,
  test_actor: ActorProbe,
}

fn world(label: &str) -> World {
  let (mut system, supervisor) = TestSystem::start(label);
  let test_actor = ActorProbe::new(&mut system);
  World { system, supervisor, test_actor }
}

fn fw(w: &mut World) -> ActorRef {
  let target = w.test_actor.reference();
  w.system.actor_of(Props::new(move || Fw { target: target.clone() }))
}

fn fw2(w: &mut World) -> ActorRef {
  let target = w.test_actor.reference();
  w.system.actor_of(Props::new(move || Fw2 { target: target.clone(), actor_ref: None }))
}

fn buffer(size: u32) -> Attributes {
  Attributes::input_buffer(size, size).expect("valid input buffer")
}

fn trigger(target: &ActorRef) {
  target.tell(TriggerAckMessage, target.no_sender());
}

#[test]
fn send_the_elements_to_the_actor_ref() {
  let mut w = world("ActorRefBackpressureSinkSpec-send");
  let fw = fw(&mut w);
  let mut source =
    ActorStreamProbe::<i32, ()>::sink(&w.supervisor, sink::<i32>(fw, Some(ACK_MESSAGE)), &Attributes::none());
  for n in 1..=3 {
    source.expect_request().send_next(n);
  }
  source.send_complete();
  w.test_actor.expect_msg(INIT_MESSAGE);
  for n in 1..=3 {
    source.pump();
    w.test_actor.expect_msg(n);
  }
  source.pump_until(Duration::from_secs(3), |interpreter| interpreter.stage(1).is_finalized());
  w.test_actor.expect_msg(COMPLETE_MESSAGE);
}

#[test]
fn send_the_elements_to_the_actor_ref2() {
  let mut w = world("ActorRefBackpressureSinkSpec-send2");
  let fw = fw(&mut w);
  let mut probe =
    ActorStreamProbe::<i32, ()>::sink(&w.supervisor, sink::<i32>(fw, Some(ACK_MESSAGE)), &Attributes::none());
  probe.expect_request().send_next(1);
  w.test_actor.expect_msg(INIT_MESSAGE);
  probe.pump();
  w.test_actor.expect_msg(1_i32);
  probe.expect_request().send_next(2);
  probe.pump();
  w.test_actor.expect_msg(2_i32);
  probe.expect_request().send_next(3);
  probe.pump();
  w.test_actor.expect_msg(3_i32);
  probe.send_complete();
  probe.pump_until(Duration::from_secs(3), |interpreter| interpreter.stage(1).is_finalized());
  w.test_actor.expect_msg(COMPLETE_MESSAGE);
}

#[test]
fn cancel_stream_when_actor_terminates() {
  let mut w = world("ActorRefBackpressureSinkSpec-cancel");
  let fw = fw(&mut w);
  let mut publisher =
    ActorStreamProbe::<i32, ()>::sink(&w.supervisor, sink::<i32>(fw.clone(), Some(ACK_MESSAGE)), &Attributes::none());
  publisher.expect_request().send_next(1);
  w.test_actor.expect_msg(INIT_MESSAGE);
  publisher.pump();
  w.test_actor.expect_msg(1_i32);
  let other = w.system.actor_of(Props::empty());
  w.test_actor.watch(&other);
  w.system.stop(&other);
  w.test_actor.expect_terminated(&other);
  publisher.expect_request().send_next(2);
  publisher.pump();
  w.test_actor.expect_msg(2_i32);
  w.system.stop(&fw);
  publisher.expect_cancellation();
}

fn backpressure_received(ack: Option<&'static str>, label: &str) {
  let mut w = world(label);
  let fw = fw2(&mut w);
  let mut publisher =
    ActorStreamProbe::<i32, ()>::sink(&w.supervisor, sink::<i32>(fw.clone(), ack), &Attributes::none());
  w.test_actor.expect_msg(INIT_MESSAGE);
  publisher.expect_request().send_next(1);
  w.test_actor.expect_no_message(TestTime::dilated(Duration::from_millis(200)));
  trigger(&fw);
  publisher.pump_until(Duration::from_millis(200), |_| false);
  w.test_actor.expect_msg(1_i32);
  publisher.expect_request().send_next(2).expect_request().send_next(3).send_complete();
  trigger(&fw);
  publisher.pump_until(Duration::from_millis(100), |_| false);
  w.test_actor.expect_msg(2_i32);
  trigger(&fw);
  publisher.pump_until(Duration::from_millis(100), |_| false);
  w.test_actor.expect_msg(3_i32);
  trigger(&fw);
  publisher.pump_until(Duration::from_millis(100), |_| false);
  w.test_actor.expect_msg(COMPLETE_MESSAGE);
}

#[test]
fn send_message_only_when_backpressure_received() {
  backpressure_received(Some(ACK_MESSAGE), "ActorRefBackpressureSinkSpec-ack");
}

#[test]
fn send_message_only_when_backpressure_received_with_any_ack_message() {
  backpressure_received(None, "ActorRefBackpressureSinkSpec-any-ack");
}

#[test]
fn keep_on_sending_even_after_the_buffer_has_been_full() {
  let buffer_size = 16;
  let stream_element_count = buffer_size + 4;
  let mut w = world("ActorRefBackpressureSinkSpec-full");
  let fw = fw2(&mut w);
  let mut source =
    ActorStreamProbe::<i32, ()>::sink(&w.supervisor, sink::<i32>(fw.clone(), Some(ACK_MESSAGE)), &buffer(16));
  let mut next = 1;
  while next <= stream_element_count && source.try_request() {
    source.send_next(next);
    next += 1;
  }
  assert_eq!(next - 1, buffer_size, "the sink stops pulling once its buffer is full");
  w.test_actor.expect_msg(INIT_MESSAGE);
  trigger(&fw);
  for i in 1..=stream_element_count {
    let mut received = None;
    assert!(
      source.pump_until(Duration::from_secs(3), |_| {
        received = w.test_actor.receive(Duration::ZERO);
        received.is_some()
      }),
      "timeout waiting for element {i}"
    );
    assert_eq!(received.and_then(|message| message.downcast_ref::<i32>().copied()), Some(i));
    while next <= stream_element_count && source.try_request() {
      source.send_next(next);
      next += 1;
    }
    if next > stream_element_count {
      source.send_complete();
      next += 1;
    }
    trigger(&fw);
  }
  assert!(source.pump_until(Duration::from_secs(3), |interpreter| interpreter.stage(1).is_finalized()));
  w.test_actor.expect_msg(COMPLETE_MESSAGE);
}

#[test]
fn work_with_one_element_buffer() {
  let mut w = world("ActorRefBackpressureSinkSpec-one");
  let fw = fw2(&mut w);
  let mut publisher =
    ActorStreamProbe::<i32, ()>::sink(&w.supervisor, sink::<i32>(fw.clone(), Some(ACK_MESSAGE)), &buffer(1));
  w.test_actor.expect_msg(INIT_MESSAGE);
  trigger(&fw);
  publisher.pump_until(Duration::from_millis(100), |_| false);
  publisher.expect_request().send_next(1);
  w.test_actor.expect_msg(1_i32);
  trigger(&fw);
  publisher.pump_until(Duration::from_millis(100), |_| false);
  w.test_actor.expect_no_message(TestTime::dilated(Duration::from_millis(200)));
  publisher.expect_request().send_next(2);
  trigger(&fw);
  publisher.pump_until(Duration::from_millis(100), |_| false);
  w.test_actor.expect_msg(2_i32);
  publisher.send_complete();
  w.test_actor.expect_msg(COMPLETE_MESSAGE);
}

#[test]
fn fail_to_materialize_with_zero_sized_input_buffer() {
  assert!(Attributes::input_buffer(0, 0).is_err(), "inputBuffer(0, 0) is rejected");
}

#[test]
fn signal_failure_on_abrupt_termination() {
  let mut w = world("ActorRefBackpressureSinkSpec-abrupt");
  let mut probe = ActorProbe::new(&mut w.system);
  let mut source = ActorStreamProbe::<String, ()>::sink(
    &w.supervisor,
    sink::<String>(probe.reference(), Some(ACK_MESSAGE)),
    &buffer(1),
  );
  probe.expect_msg(INIT_MESSAGE);
  source.shutdown();
  probe.expect_msg(FAIL_MESSAGE);
}

#[test]
fn signal_completion_after_last_message_has_been_acked() {
  let mut w = world("ActorRefBackpressureSinkSpec-last-ack");
  let mut probe = ActorProbe::new(&mut w.system);
  let mut source = ActorStreamProbe::<String, ()>::sink(
    &w.supervisor,
    sink::<String>(probe.reference(), Some(ACK_MESSAGE)),
    &buffer(1),
  );
  source.expect_request().send_next(String::from("hello world")).send_complete();
  probe.expect_msg(INIT_MESSAGE);
  probe.last_sender().tell(ACK_MESSAGE, probe.reference());
  source.pump();
  probe.expect_msg(String::from("hello world"));
  probe.expect_no_message(TestTime::dilated(Duration::from_millis(100)));
  probe.last_sender().tell(ACK_MESSAGE, probe.reference());
  source.pump();
  probe.expect_msg(COMPLETE_MESSAGE);
}

#[test]
fn an_adapter_panic_still_sends_the_failure_message() {
  let mut w = world("ActorRefBackpressureSinkSpec-adapter-panic");
  let target = w.test_actor.reference();
  let sink = Box::new(ActorRefBackpressureSink::<i32>::new(
    target,
    |_, _| panic!("message adapter panicked"),
    |_| Message::new(INIT_MESSAGE),
    Some(ACK_MESSAGE),
    Message::new(COMPLETE_MESSAGE),
    |_| Message::new(FAIL_MESSAGE),
  ));
  let mut publisher = ActorStreamProbe::<i32, ()>::sink(&w.supervisor, sink, &buffer(1));
  w.test_actor.expect_msg(INIT_MESSAGE);
  w.test_actor.last_sender().tell(ACK_MESSAGE, w.test_actor.reference());
  publisher.expect_request().send_next(1);
  assert!(publisher.pump_until(Duration::from_secs(3), |interpreter| interpreter.stage(1).is_finalized()));
  w.test_actor.expect_msg(FAIL_MESSAGE);
  w.test_actor.expect_no_message(Duration::ZERO);
}

// ActorRefBackpressureSinkStage.scala:43,70-75,107-111 — `preStart` makes and watches the stage actor before it calls
// `onInitMessage`, and `self` is the implicit sender of the message of `postStop`.
#[test]
fn an_init_factory_panic_sends_the_failure_message_from_the_stage() {
  let mut w = world("ActorRefBackpressureSinkSpec-init-panic");
  let stage = Arc::new(Mutex::new(None));
  let given = stage.clone();
  let sink = Box::new(ActorRefBackpressureSink::<i32>::new(
    w.test_actor.reference(),
    |_, element| Message::new(element),
    move |self_ref| {
      *given.lock().unwrap_or_else(PoisonError::into_inner) = Some(self_ref.clone());
      panic!("the init factory panics (expected)")
    },
    Some(ACK_MESSAGE),
    Message::new(COMPLETE_MESSAGE),
    |error| {
      assert!(error.downcast_ref::<AbruptStageTerminationError>().is_some(), "{error:?}");
      Message::new(FAIL_MESSAGE)
    },
  ));
  let mut publisher = ActorStreamProbe::<i32, ()>::sink(&w.supervisor, sink, &buffer(1));
  assert!(publisher.pump_until(Duration::from_secs(3), |interpreter| interpreter.stage(1).is_finalized()));
  w.test_actor.expect_msg(FAIL_MESSAGE);
  assert!(!w.test_actor.last_had_no_sender(), "the stage hides itself from its target");
  let stage = stage.lock().unwrap_or_else(PoisonError::into_inner).take();
  assert_eq!(Some(w.test_actor.last_sender()), stage);
  w.test_actor.expect_no_message(Duration::ZERO);
}

fn sink_with_ack<A: Any + PartialEq + Send + Sync>(w: &World, ack: A) -> ActorStreamProbe<i32, ()> {
  let sink = Box::new(ActorRefBackpressureSink::<i32>::new(
    w.test_actor.reference(),
    |_, element| Message::new(element),
    |_| Message::new(INIT_MESSAGE),
    Some(ack),
    Message::new(COMPLETE_MESSAGE),
    |_| Message::new(FAIL_MESSAGE),
  ));
  ActorStreamProbe::<i32, ()>::sink(&w.supervisor, sink, &buffer(1))
}

fn verify_ack<A: Any + PartialEq + Send + Sync, B: Any + Copy + Send + Sync, C: Any + Copy + Send + Sync>(
  label: &str,
  expected: A,
  reply: B,
  nonmatching_reply: C,
) {
  let mut w = world(label);
  let mut publisher = sink_with_ack(&w, expected);
  w.test_actor.expect_msg(INIT_MESSAGE);
  let stage = w.test_actor.last_sender();
  let sender = w.test_actor.reference();
  publisher.expect_request().send_next(42).send_complete();
  stage.tell(nonmatching_reply, sender.clone());
  publisher.pump();
  w.test_actor.expect_no_message(Duration::ZERO);
  stage.tell(reply, sender.clone());
  publisher.pump();
  let element = w.test_actor.receive(Duration::ZERO).expect("the equal ACK releases the element");
  assert_eq!(element.downcast_ref::<i32>(), Some(&42));
  stage.tell(nonmatching_reply, sender.clone());
  publisher.pump();
  w.test_actor.expect_no_message(Duration::ZERO);
  stage.tell(reply, sender);
  publisher.pump();
  w.test_actor.expect_msg(COMPLETE_MESSAGE);
}

#[test]
fn equal_scala_primitive_acks_advance_the_sink_across_types() {
  verify_ack("Sink-Int-Long", 1_i32, 1_i64, 2_i64);
  verify_ack("Sink-Long-Int", 1_i64, 1_i32, 2_i64);
  verify_ack("Sink-Byte-Double", 1_i8, 1_f64, 2_i64);
  verify_ack("Sink-Char-Int", 'a', 97_i32, 2_i64);
  verify_ack("Sink-Long-Float", 16_777_217_i64, 16_777_216_f32, 2_i64);
}

#[derive(PartialEq)]
struct ConfiguredAck(CountedAck);

#[derive(PartialEq)]
struct ReturnedAck(CountedAck);

struct UnrelatedAck;

impl PartialEq<ReturnedAck> for ConfiguredAck {
  fn eq(&self, other: &ReturnedAck) -> bool {
    self.0 == other.0
  }
}

impl PartialEq<ConfiguredAck> for ReturnedAck {
  fn eq(&self, other: &ConfiguredAck) -> bool {
    self.0 == other.0
  }
}

struct AckProbe {
  world: World,
  publisher: ActorStreamProbe<i32, ()>,
  stage: ActorRef,
}

impl AckProbe {
  fn new(mut world: World, mut publisher: ActorStreamProbe<i32, ()>) -> Self {
    world.test_actor.expect_msg(INIT_MESSAGE);
    let stage = world.test_actor.last_sender();
    publisher.expect_request().send_next(42).send_complete();
    Self { world, publisher, stage }
  }

  fn reply(&mut self, reply: impl Any + Send + Sync) -> Option<Message> {
    self.stage.tell(reply, self.world.test_actor.reference());
    self.publisher.pump();
    let received = self.world.test_actor.receive(Duration::ZERO);
    self.world.test_actor.expect_no_message(Duration::ZERO);
    received
  }

  fn expect_signal(&mut self, ack: impl Any + Send + Sync, phase: usize) {
    let received = self.reply(ack).expect("one signal after the acknowledgement");
    if phase == 0 {
      assert_eq!(received.downcast_ref::<i32>(), Some(&42));
    } else {
      assert_eq!(received.downcast_ref::<&str>(), Some(&COMPLETE_MESSAGE));
    }
  }
}

fn configured_sink_with_reply_type<A, B>(world: &World, ack: Option<A>) -> ActorStreamProbe<i32, ()>
where
  A: Any + PartialEq + PartialEq<B> + Send + Sync,
  B: Any + Send + Sync,
{
  let sink = ActorRefBackpressureSink::<i32>::new_with_ack_type::<A, B>(
    world.test_actor.reference(),
    |_, value| Message::new(value),
    |_| Message::new(INIT_MESSAGE),
    ack,
    Message::new(COMPLETE_MESSAGE),
    |_| Message::new(FAIL_MESSAGE),
  );
  ActorStreamProbe::<i32, ()>::sink(&world.supervisor, Box::new(sink), &buffer(1))
}

fn verify_legacy_reply<A, B>(label: &str, configured: impl Fn(CountedAck) -> A, returned: impl Fn(CountedAck) -> B)
where
  A: Any + PartialEq + PartialEq<B> + Send + Sync,
  B: Any + Send + Sync,
{
  let configured_calls = Arc::new(AtomicUsize::new(0));
  let reply_calls = Arc::new(AtomicUsize::new(0));
  let world = world(label);
  let sink = sink_with_ack(&world, configured(CountedAck::new(7, &configured_calls)));
  let mut probe = AckProbe::new(world, sink);
  for phase in 0..2 {
    assert!(probe.reply(returned(CountedAck::new(8, &reply_calls))).is_none());
    assert!(probe.reply(UnrelatedAck).is_none());
    assert!(probe.reply(returned(CountedAck::new(7, &reply_calls))).is_none());
    assert_eq!(configured_calls.load(Ordering::SeqCst), phase);
    probe.expect_signal(configured(CountedAck::new(7, &reply_calls)), phase);
    assert_eq!(configured_calls.load(Ordering::SeqCst), phase + 1);
    assert_eq!(reply_calls.load(Ordering::SeqCst), 0);
  }
}

#[test]
fn user_ack_types_compare_only_with_the_configured_type() {
  verify_legacy_reply("Sink-Configured-Returned", ConfiguredAck, ReturnedAck);
  verify_legacy_reply("Sink-Returned-Configured", ReturnedAck, ConfiguredAck);
}

fn verify_selected_reply<A, B, R>(
  label: &str,
  configured: impl FnOnce(CountedAck) -> A,
  reply: impl Fn(CountedAck) -> R,
) where
  A: Any + PartialEq + PartialEq<B> + Send + Sync,
  B: Any + Send + Sync,
  R: Any + Send + Sync,
{
  let configured_calls = Arc::new(AtomicUsize::new(0));
  let reply_calls = Arc::new(AtomicUsize::new(0));
  let world = world(label);
  let sink = configured_sink_with_reply_type::<A, B>(&world, Some(configured(CountedAck::new(7, &configured_calls))));
  let mut probe = AckProbe::new(world, sink);
  for phase in 0..2 {
    assert!(probe.reply(reply(CountedAck::new(8, &reply_calls))).is_none());
    assert_eq!(configured_calls.load(Ordering::SeqCst), 2 * phase + 1);
    assert!(probe.reply(UnrelatedAck).is_none());
    assert_eq!(configured_calls.load(Ordering::SeqCst), 2 * phase + 1);
    probe.expect_signal(reply(CountedAck::new(7, &reply_calls)), phase);
    assert_eq!(configured_calls.load(Ordering::SeqCst), 2 * (phase + 1));
    assert_eq!(reply_calls.load(Ordering::SeqCst), 0);
  }
}

#[test]
fn explicit_ack_reply_type_compares_from_the_configured_value_once() {
  verify_selected_reply::<ConfiguredAck, ReturnedAck, _>("Sink-Explicit-Forward", ConfiguredAck, ReturnedAck);
  verify_selected_reply::<ReturnedAck, ConfiguredAck, _>("Sink-Explicit-Reverse", ReturnedAck, ConfiguredAck);
  verify_selected_reply::<ConfiguredAck, ReturnedAck, _>("Sink-Explicit-Same", ConfiguredAck, ConfiguredAck);
  verify_selected_reply::<ConfiguredAck, ConfiguredAck, _>("Sink-Explicit-Overlap", ConfiguredAck, ConfiguredAck);
}

#[test]
fn explicit_ack_type_with_no_value_accepts_every_reply() {
  let calls = Arc::new(AtomicUsize::new(0));
  let world = world("Sink-Explicit-None");
  let sink = configured_sink_with_reply_type::<ConfiguredAck, ReturnedAck>(&world, None);
  let mut probe = AckProbe::new(world, sink);
  probe.expect_signal(ReturnedAck(CountedAck::new(8, &calls)), 0);
  probe.expect_signal(UnrelatedAck, 1);
  assert_eq!(calls.load(Ordering::SeqCst), 0);
}

#[test]
fn rust_only_primitive_acks_compare_with_the_configured_type() {
  verify_ack("Sink-Rust-U32", 1_u32, 1_u32, 1_i32);
  verify_ack("Sink-Rust-Char", '💡', '💡', 0x1F4A1_i32);
}

struct CountedAck {
  id: u32,
  comparisons: Arc<AtomicUsize>,
}

impl CountedAck {
  fn new(id: u32, comparisons: &Arc<AtomicUsize>) -> Self {
    Self { id, comparisons: comparisons.clone() }
  }
}

impl PartialEq for CountedAck {
  fn eq(&self, other: &Self) -> bool {
    self.comparisons.fetch_add(1, Ordering::SeqCst);
    self.id == other.id
  }
}

#[test]
fn same_type_ack_compares_from_the_configured_value_once() {
  let mut w = world("Sink-Same-Type-Ack");
  let expected_calls = Arc::new(AtomicUsize::new(0));
  let reply_calls = Arc::new(AtomicUsize::new(0));
  let mut publisher = sink_with_ack(&w, CountedAck { id: 7, comparisons: expected_calls.clone() });
  w.test_actor.expect_msg(INIT_MESSAGE);
  let stage = w.test_actor.last_sender();
  let sender = w.test_actor.reference();
  publisher.expect_request().send_next(42).send_complete();

  for phase in 0..2 {
    stage.tell(CountedAck { id: 8, comparisons: reply_calls.clone() }, sender.clone());
    publisher.pump();
    w.test_actor.expect_no_message(Duration::ZERO);
    assert_eq!(
      (expected_calls.load(Ordering::SeqCst), reply_calls.load(Ordering::SeqCst)),
      (2 * phase + 1, 0),
      "one comparison from the configured value for a different ID"
    );

    stage.tell(CountedAck { id: 7, comparisons: reply_calls.clone() }, sender.clone());
    publisher.pump();
    if phase == 0 {
      w.test_actor.expect_msg(42_i32);
    } else {
      w.test_actor.expect_msg(COMPLETE_MESSAGE);
    }
    w.test_actor.expect_no_message(Duration::ZERO);
    assert_eq!(
      (expected_calls.load(Ordering::SeqCst), reply_calls.load(Ordering::SeqCst)),
      (2 * (phase + 1), 0),
      "one comparison from the configured value for the matching ID"
    );
  }
}

fn verify_nan_ignored<A, B>(label: &str, configured: A, reply: B)
where
  A: Any + PartialEq + Send + Sync,
  B: Any + Copy + Send + Sync,
{
  let world = world(label);
  let sink = sink_with_ack(&world, configured);
  let mut probe = AckProbe::new(world, sink);
  assert!(probe.reply(reply).is_none(), "{label}: a NaN reply must not release the element");
  assert!(probe.reply(reply).is_none(), "{label}: a NaN reply must not complete the stream");
}

#[test]
fn nan_acks_never_advance_the_sink() {
  let float_nan = f32::from_bits(0x7fc0_0001);
  let double_nan = f64::from_bits(0x7ff8_0000_2000_0000);
  verify_nan_ignored("Sink-Float-NaN-Float", float_nan, float_nan);
  verify_nan_ignored("Sink-Float-NaN-Double", float_nan, double_nan);
  verify_nan_ignored("Sink-Double-NaN-Float", double_nan, float_nan);
  verify_ack("Sink-Float-after-Float-NaN", 1.25_f32, 1.25_f32, float_nan);
  verify_ack("Sink-Float-after-Double-NaN", 1.25_f32, 1.25_f32, double_nan);
  verify_ack("Sink-Double-after-Float-NaN", 1.25_f64, 1.25_f64, float_nan);
}

static SHARED_FLOAT_NAN: f32 = f32::from_bits(0x7fc0_0001);
static OTHER_FLOAT_NAN: f32 = f32::from_bits(0x7fc0_0001);
static SHARED_DOUBLE_NAN: f64 = f64::from_bits(0x7ff8_0000_2000_0000);
static OTHER_DOUBLE_NAN: f64 = f64::from_bits(0x7ff8_0000_2000_0000);

fn verify_shared_nan<A>(label: &str, configured: A, same_instance: A, same_bits: A)
where
  A: Any + PartialEq + Send + Sync,
{
  let world = world(label);
  let sink = sink_with_ack(&world, configured);
  let mut probe = AckProbe::new(world, sink);
  assert!(probe.reply(same_bits).is_none(), "{label}: a NaN in another instance must not release the element");
  probe.expect_signal(same_instance, 0);
}

#[test]
fn a_shared_nan_ack_matches_only_its_own_instance() {
  let double = Arc::new(f64::from_bits(0x7ff8_0000_2000_0000));
  verify_shared_nan("Sink-Arc-Double-NaN", double.clone(), double, Arc::new(f64::from_bits(0x7ff8_0000_2000_0000)));
  let float = Arc::new(f32::from_bits(0x7fc0_0001));
  verify_shared_nan("Sink-Arc-Float-NaN", float.clone(), float, Arc::new(f32::from_bits(0x7fc0_0001)));
  verify_shared_nan("Sink-Static-Double-NaN", &SHARED_DOUBLE_NAN, &SHARED_DOUBLE_NAN, &OTHER_DOUBLE_NAN);
  verify_shared_nan("Sink-Static-Float-NaN", &SHARED_FLOAT_NAN, &SHARED_FLOAT_NAN, &OTHER_FLOAT_NAN);
}

#[test]
fn integer_acks_round_directly_to_the_float_type() {
  let float_edge = 1_i64 << 24;
  for integer in [
    float_edge,
    float_edge + 1,
    float_edge + 2,
    float_edge + 3,
    float_edge + 4,
    -float_edge - 1,
    -float_edge - 3,
    i64::MIN,
    i64::MAX,
  ] {
    let nearest = integer as f32;
    for neighbor in [nearest.next_down(), nearest.next_up()] {
      verify_ack("Sink-Long-Float", integer, nearest, neighbor);
      verify_ack("Sink-Float-Long", neighbor, neighbor, integer);
    }
    verify_ack("Sink-Float-Long-direct", nearest, integer, 0_i64);
  }
  let double_edge = 1_i64 << 53;
  for integer in [
    double_edge,
    double_edge + 1,
    double_edge + 2,
    double_edge + 3,
    double_edge + 4,
    -double_edge - 1,
    -double_edge - 3,
    i64::MIN,
    i64::MAX,
  ] {
    let nearest = integer as f64;
    for neighbor in [nearest.next_down(), nearest.next_up()] {
      verify_ack("Sink-Long-Double", integer, nearest, neighbor);
      verify_ack("Sink-Double-Long", neighbor, neighbor, integer);
    }
    verify_ack("Sink-Double-Long-direct", nearest, integer, 0_i64);
  }
}

#[test]
fn a_long_ack_is_not_rounded_through_double() {
  let integer = (1_i64 << 62) + (1_i64 << 38) + 1;
  let double_rounded = (integer as f64) as f32;
  assert_ne!(double_rounded, integer as f32);
  verify_ack("Sink-Long-Float-direct", integer, integer as f32, double_rounded);
  verify_ack("Sink-Float-Long-not-via-Double", double_rounded, double_rounded, integer);
  verify_ack("Sink-Float-Long-rounded", integer as f32, integer, 0_i64);
}

#[test]
fn zeros_subnormals_infinities_and_chars_compare_by_value() {
  let subnormal = f32::from_bits(1);
  verify_ack("Sink-Float-subnormal-Double", subnormal, f64::from(subnormal), 0.0_f64);
  verify_ack("Sink-Double-subnormal-Float", f64::from(subnormal), subnormal, 0.0_f32);
  verify_ack("Sink-Float-negative-zero", -0.0_f32, 0.0_f64, f64::from_bits(1));
  verify_ack("Sink-Double-negative-zero", -0.0_f64, 0.0_f32, f32::from_bits(1));
  verify_ack("Sink-Double-infinity", f64::INFINITY, f32::INFINITY, f32::NEG_INFINITY);
  verify_ack("Sink-Float-infinity", f32::INFINITY, f64::INFINITY, f64::NEG_INFINITY);
  verify_ack("Sink-Char-max-Int", '\u{ffff}', 65535_i32, 65536_i32);
  verify_ack("Sink-Int-Char-max", 65535_i32, '\u{ffff}', '\u{10000}');
  verify_ack("Sink-Char-outside-BMP", '\u{10000}', '\u{10000}', 65536_i32);
  verify_ack("Sink-Int-Char-outside-BMP", 65536_i32, 65536_i32, '\u{10000}');
}

/// Runs the sink on a target that panics at the completion message, and returns what the target got.
fn told_to_a_target_that_panics_at_the_end(label: &str, elements: i32) -> Vec<String> {
  let mut w = world(label);
  let told = Arc::new(Mutex::new(Vec::new()));
  let record = told.clone();
  let target = w.system.function_ref("panics-at-the-end", move |sender, message| {
    record.lock().unwrap_or_else(PoisonError::into_inner).push(message.display_text());
    assert!(message != COMPLETE_MESSAGE, "the target refuses the completion (expected)");
    if let Some(stage) = sender {
      stage.tell(ACK_MESSAGE, stage.no_sender());
    }
  });
  let mut source =
    ActorStreamProbe::<i32, ()>::sink(&w.supervisor, sink::<i32>(target, Some(ACK_MESSAGE)), &Attributes::none());
  for element in 1..=elements {
    source.expect_request().send_next(element);
  }
  source.send_complete();
  assert!(source.pump_until(Duration::from_secs(3), |interpreter| interpreter.stage(1).is_finalized()));
  let told = told.lock().unwrap_or_else(PoisonError::into_inner);
  told.clone()
}

/// `finish` sets `completionSignalled` after the completion message, and `postStop` reads it
/// (`ActorRefBackpressureSinkStage.scala:81-85,107-111`). A tell of Pekko does not throw. A function reference runs on
/// the caller here, so a panic of the target takes the place of the flag.
#[test]
fn a_target_that_panics_at_the_completion_message_hears_of_the_abrupt_end() {
  let at_once = told_to_a_target_that_panics_at_the_end("ActorRefBackpressureSinkSpec-panic-at-once", 0);
  assert_eq!(at_once, [INIT_MESSAGE, COMPLETE_MESSAGE, FAIL_MESSAGE]);
  let drained = told_to_a_target_that_panics_at_the_end("ActorRefBackpressureSinkSpec-panic-drained", 2);
  assert_eq!(drained, [INIT_MESSAGE, "1", "2", COMPLETE_MESSAGE, FAIL_MESSAGE]);
}
