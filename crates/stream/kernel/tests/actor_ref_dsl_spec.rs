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

//! `Source.actorRef`, `Source.actorRefWithBackpressure`, `Sink.actorRef` and `Sink.actorRefWithBackpressure`
//! as plain `Source` and `Sink` values.
//!
//! Apache Pekko v2.0.0: `scaladsl/Source.scala:753-793` and `scaladsl/Sink.scala:619-698`. The cases follow
//! `ActorRefSourceSpec.scala`, `ActorRefBackpressureSourceSpec.scala`, `ActorRefSinkSpec.scala` and
//! `ActorRefBackpressureSinkSpec.scala`.

extern crate fraktor_actor;

#[allow(dead_code, reason = "the actor interop tests share these helpers, and each test uses a part of them")]
mod support {
  mod actor_probe;
  mod test_system;
  mod test_time;

  pub(super) use actor_probe::ActorProbe;
  pub(super) use test_system::TestSystem;
  use test_time::TestTime;
}

mod actor_ref_dsl {
  use super::{
    completion, failure, start, ActorProbe, ActorRef, CompletionMatcher, CompletionStrategy, FailureMatcher, Message,
    NotUsed, OverflowStrategy, Sink, Source, StageMessage, StageTarget, StreamError,
  };

  mod user_value_drops;
}

use std::sync::atomic::{AtomicUsize, Ordering};

use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, actor_system::ActorSystem, Props},
  message::Message,
};
use fraktor_stream_kernel::kernel::{
  actor_interop::{CompletionMatcher, CompletionStrategy, FailureMatcher, StageMessage, StageTarget},
  attributes::Attributes,
  dsl::{Sink, Source},
  error::StreamError,
  graph_ops::GraphDsl,
  materializer::StreamMaterializer,
  operators::OverflowStrategy,
  stage::MaterializationEnv,
  stage_actor::StreamSupervisor,
  traversal::NotUsed,
};
use support::{ActorProbe, TestSystem};

fn start(name: &str) -> (ActorSystem, StreamSupervisor, StreamMaterializer) {
  let (system, supervisor) = TestSystem::start(name);
  let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
  (system, supervisor, materializer)
}

fn completion() -> CompletionMatcher {
  CompletionMatcher::new(|message| message.downcast_ref::<&str>().map(|_| CompletionStrategy::Draining))
}

fn failure() -> FailureMatcher {
  FailureMatcher::new(|message| message.downcast_ref::<StreamError>().cloned())
}

fn plain_source() -> Source<i32, ActorRef> {
  Source::actor_ref(completion(), failure(), 10, OverflowStrategy::Fail)
}

fn acknowledged_source() -> Source<i32, ActorRef> {
  Source::actor_ref_with_backpressure(Message::new("ack"), completion(), failure())
}

/// Tells `probe` every element, then `done` or the text of the failure.
fn told(probe: &ActorProbe) -> Sink<i32, NotUsed> {
  Sink::actor_ref(probe.reference(), Message::new("done"), |error| Message::new(error.to_string()))
}

/// An actor of its own for each materialization, which `probe` watches and is told about.
fn one_per_stream(system: &ActorSystem, probe: &ActorProbe) -> StageTarget {
  let (system, probe, started) = (system.downgrade(), probe.reference(), AtomicUsize::new(0));
  StageTarget::per_materialization(move |_cx| {
    let name = format!("target-of-{}-{}", probe.path().name(), started.fetch_add(1, Ordering::Relaxed));
    let actor = system.system_actor_of(Props::empty(), &name).map_err(StreamError::from_error)?;
    probe.tell(actor.clone(), probe.no_sender());
    system.watch(&probe, &actor);
    Ok(actor)
  })
}

// ActorRefSourceSpec.scala:35-49,186-195
#[test]
fn an_actor_ref_source_emits_what_its_actor_receives_until_it_completes() {
  let (mut system, _supervisor, materializer) = start("ActorRefDsl-source");
  let mut out = ActorProbe::new(&mut system);
  let source = plain_source();
  for element in [1, 2] {
    let actor = source.clone().to(told(&out)).run(&materializer).expect("the stream runs");
    actor.tell(element, actor.no_sender());
    out.expect_msg(element);
    actor.tell("complete", actor.no_sender());
    out.expect_msg("done");
  }
}

// ActorRefSourceSpec.scala:197-207
#[test]
fn an_actor_ref_source_fails_with_the_matched_failure() {
  let (mut system, _supervisor, materializer) = start("ActorRefDsl-source-failure");
  let mut out = ActorProbe::new(&mut system);
  let actor = plain_source().to(told(&out)).run(&materializer).expect("the stream runs");
  actor.tell(StreamError::from_message("oh dear"), actor.no_sender());
  out.expect_msg("oh dear".to_owned());
}

// Source.scala:758-759
#[test]
#[should_panic(expected = "Backpressure")]
fn an_actor_ref_source_refuses_backpressure() {
  let _source = Source::<i32>::actor_ref(completion(), failure(), 10, OverflowStrategy::Backpressure);
}

// ActorRefBackpressureSourceSpec.scala:35-58 — the sender of an element gets its acknowledgement.
#[test]
fn an_acknowledged_source_answers_the_sender() {
  let (mut system, _supervisor, materializer) = start("ActorRefDsl-ack-sender");
  let (mut out, mut sender) = (ActorProbe::new(&mut system), ActorProbe::new(&mut system));
  let actor = acknowledged_source().to(told(&out)).run(&materializer).expect("the stream runs");
  for element in [1, 2] {
    actor.tell(element, sender.reference());
    out.expect_msg(element);
    sender.expect_msg("ack");
  }
}

// Source.scala:766-772 — `ackTo` gets it instead.
#[test]
fn an_acknowledged_source_answers_the_given_actor() {
  let (mut system, _supervisor, materializer) = start("ActorRefDsl-ack-to");
  let (mut out, mut acks) = (ActorProbe::new(&mut system), ActorProbe::new(&mut system));
  let source =
    Source::actor_ref_with_ack(Some(StageTarget::from(acks.reference())), Message::new(7), completion(), failure());
  let actor = source.to(told(&out)).run(&materializer).expect("the stream runs");
  actor.tell(1, actor.no_sender());
  out.expect_msg(1);
  acks.expect_msg(7);
}

// ActorRefBackpressureSinkSpec.scala:110-132
#[test]
fn an_acknowledging_sink_sends_an_element_for_each_acknowledgement() {
  let (mut system, _supervisor, materializer) = start("ActorRefDsl-ack-sink");
  let mut target = ActorProbe::new(&mut system);
  let sink = Sink::actor_ref_with_backpressure(
    target.reference(),
    Message::new("init"),
    Some("ack"),
    Message::new("done"),
    |error| Message::new(error.to_string()),
  );
  let _mat = Source::from_vec(vec![1, 2]).to(sink).run(&materializer).expect("the stream runs");
  target.expect_msg("init");
  for element in [1, 2] {
    target.last_sender().tell("ack", target.reference());
    target.expect_msg(element);
  }
  target.last_sender().tell("ack", target.reference());
  target.expect_msg("done");
}

// Sink.scala:643-657 — the adapters get the actor that expects the acknowledgements.
#[test]
fn an_adapting_sink_passes_its_actor_to_the_adapters() {
  let (mut system, _supervisor, materializer) = start("ActorRefDsl-adapted-sink");
  let mut target = ActorProbe::new(&mut system);
  let sink = Sink::actor_ref_with_ack(
    target.reference(),
    |acks, element: i32| Message::new((acks.clone(), element)),
    |acks| Message::new(acks.clone()),
    None::<()>,
    Message::new("done"),
    |error| Message::new(error.to_string()),
  );
  let _mat = Source::from_vec(vec![5]).to(sink).run(&materializer).expect("the stream runs");
  let acks = target.expect_msg_type::<ActorRef>();
  acks.tell("anything", acks.no_sender());
  assert_eq!(target.expect_msg_type::<(ActorRef, i32)>(), (acks.clone(), 5));
  acks.tell("anything", acks.no_sender());
  target.expect_msg("done");
}

#[test]
fn a_delivering_sink_tells_its_target_through_the_function() {
  let (mut system, _supervisor, materializer) = start("ActorRefDsl-delivery");
  let mut target = ActorProbe::new(&mut system);
  let recipient = target.reference();
  let sink = Sink::actor_ref_with_delivery(
    target.reference(),
    move |element: i32| recipient.tell(format!("told {element}"), recipient.no_sender()),
    100,
    |_error| 200,
  );
  let _mat = Source::from_vec(vec![1]).to(sink).run(&materializer).expect("the stream runs");
  target.expect_msg("told 1".to_owned());
  target.expect_msg("told 100".to_owned());
}

/// Each stream gets a target of its own, which stops with the stage.
#[test]
fn a_target_of_one_stream_stops_with_its_stage() {
  let (mut system, _supervisor, materializer) = start("ActorRefDsl-own-target");
  let (mut out, mut targets) = (ActorProbe::new(&mut system), ActorProbe::new(&mut system));
  let source: Source<i32, ActorRef> =
    Source::actor_ref_with_ack(Some(one_per_stream(&system, &targets)), Message::new(7), completion(), failure());
  let mut seen: Vec<ActorRef> = Vec::new();
  for _stream in 0..2 {
    let actor = source.clone().to(told(&out)).run(&materializer).expect("the stream runs");
    let own = targets.expect_msg_type::<ActorRef>();
    assert!(!seen.contains(&own), "two streams share {}", own.path());
    actor.tell("complete", actor.no_sender());
    out.expect_msg("done");
    targets.expect_terminated(&own);
    seen.push(own);
  }
}

/// The sinks own such a target too.
#[test]
fn a_target_of_one_stream_stops_with_a_sink() {
  let (mut system, _supervisor, materializer) = start("ActorRefDsl-own-sink-target");
  let mut targets = ActorProbe::new(&mut system);
  let target = one_per_stream(&system, &targets);
  let plain = Sink::actor_ref_with_delivery(target.clone(), |_element: i32| {}, 0, |_error| 0);
  let acknowledging = Sink::actor_ref_with_ack(
    target,
    |_acks, element: i32| Message::new(element),
    |_acks| Message::new("init"),
    None::<()>,
    Message::new("done"),
    |error| Message::new(error.to_string()),
  );
  for sink in [plain, acknowledging] {
    let _mat = Source::from_vec(Vec::new()).to(sink).run(&materializer).expect("the stream runs");
    let own = targets.expect_msg_type::<ActorRef>();
    targets.expect_terminated(&own);
  }
}

/// Runs the stages of `source` without an actor for the stream, so that they see `supervisor` as it is.
fn create(source: &Source<i32, ActorRef>, supervisor: &StreamSupervisor) -> Option<StreamError> {
  let mut builder = GraphDsl::new();
  let (outlet, reference) = source.graph().add_to(&mut builder).expect("source");
  let (inlet, _) = Sink::<i32, _>::ignore().graph().add_to(&mut builder).expect("sink");
  builder.connect(outlet, inlet).expect("one connection");
  let graph = builder.build(reference).expect("a closed graph");
  graph.materialize(&MaterializationEnv::empty().with_supervisor(supervisor.clone())).err()
}

#[test]
fn a_target_of_a_stage_that_cannot_start_stops_at_once() {
  let (mut system, supervisor, materializer) = start("ActorRefDsl-failed-stage");
  let mut targets = ActorProbe::new(&mut system);
  let source =
    Source::actor_ref_with_ack(Some(one_per_stream(&system, &targets)), Message::new(7), completion(), failure());
  materializer.shutdown();
  system.run_until_idle();
  assert!(create(&source, &supervisor).is_some(), "a stopped supervisor takes no stage actor");
  let own = targets.expect_msg_type::<ActorRef>();
  targets.expect_terminated(&own);
}

#[test]
fn a_target_that_does_not_resolve_fails_the_stream() {
  let (_system, _supervisor, materializer) = start("ActorRefDsl-no-target");
  let missing = || StageTarget::per_materialization(|_cx| Err(StreamError::from_message("no such actor")));
  let source: Source<i32, ActorRef> =
    Source::actor_ref_with_ack(Some(missing()), Message::new(7), completion(), failure());
  let plain = Sink::actor_ref_with_delivery(missing(), |_element: i32| {}, 0, |_error| 0);
  let acknowledging = Sink::actor_ref_with_ack(
    missing(),
    |_acks, element: i32| Message::new(element),
    |_acks| Message::new("init"),
    None::<()>,
    Message::new("done"),
    |error| Message::new(error.to_string()),
  );
  for outcome in [
    source.to(Sink::ignore()).run(&materializer).map(drop),
    Source::from_vec(vec![1]).to(plain).run(&materializer).map(drop),
    Source::from_vec(vec![1]).to(acknowledging).run(&materializer).map(drop),
  ] {
    assert_eq!(outcome.expect_err("no target").to_string(), "no such actor");
  }
}

// ActorRefSourceSpec.scala:209-219, with the default names of `Stages.scala:139-140`.
#[test]
fn the_name_of_a_source_reaches_its_actor() {
  let (_system, _supervisor, materializer) = start("ActorRefDsl-names");
  for (source, name) in [
    (plain_source(), "actorRefSource"),
    (plain_source().named("orders"), "orders"),
    (plain_source().with_attributes(Attributes::name("bills")), "bills"),
    (acknowledged_source(), "actorRefWithBackpressureSource"),
    (acknowledged_source().named("jobs"), "jobs"),
  ] {
    let actor = source.to(Sink::ignore()).run(&materializer).expect("the stream runs");
    let path = actor.path().to_string();
    assert!(path.contains(name), "{path} does not contain {name}");
  }
}

fn outlet_wired_twice(source: &Source<i32, ActorRef>) -> String {
  let mut builder = GraphDsl::new();
  let (outlet, _) = source.graph().add_to(&mut builder).expect("source");
  let (first, _) = Sink::<i32, _>::ignore().graph().add_to(&mut builder).expect("sink");
  let (second, _) = Sink::<i32, _>::ignore().graph().add_to(&mut builder).expect("sink");
  builder.connect(outlet, first).expect("a free outlet");
  builder.connect(outlet, second).expect_err("a wired outlet").to_string()
}

fn inlet_wired_twice(sink: &Sink<i32, NotUsed>) -> String {
  let mut builder = GraphDsl::new();
  let (inlet, _) = sink.graph().add_to(&mut builder).expect("sink");
  let (first, _) = Source::<i32>::never().graph().add_to(&mut builder).expect("source");
  let (second, _) = Source::<i32>::never().graph().add_to(&mut builder).expect("source");
  builder.connect(first, inlet).expect("a free inlet");
  builder.connect(second, inlet).expect_err("a wired inlet").to_string()
}

// The ports are those of `ActorRefSource.scala:42`, `ActorRefBackpressureSource.scala:39`,
// `ActorRefSinkStage.scala:33` and `ActorRefBackpressureSinkStage.scala:37`.
#[test]
fn a_port_has_the_name_of_pekko() {
  let (mut system, _supervisor, _materializer) = start("ActorRefDsl-ports");
  let target = ActorProbe::new(&mut system);
  let acknowledging = Sink::actor_ref_with_backpressure(
    target.reference(),
    Message::new("init"),
    Some("ack"),
    Message::new("done"),
    |error| Message::new(error.to_string()),
  );
  assert_eq!(outlet_wired_twice(&plain_source()), "[actorRefSource.out] is already connected");
  assert_eq!(outlet_wired_twice(&acknowledged_source()), "[actorRefSource.out] is already connected");
  assert_eq!(inlet_wired_twice(&told(&target)), "[ActorRefSink.in] is already connected");
  assert_eq!(inlet_wired_twice(&acknowledging), "[ActorRefBackpressureSink.in] is already connected");
}
