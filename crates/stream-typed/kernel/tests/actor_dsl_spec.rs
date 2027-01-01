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

//! `ActorSource`, `ActorSink` and `PubSub` as plain `Source` and `Sink` values on a real materializer.
//!
//! Apache Pekko v2.0.0: `ActorSource.scala:59-107`, `ActorSink.scala:43-112`, `PubSub.scala:46-73`. The
//! cases follow `ActorSourceSinkSpec.scala:39-176` and `PubSubSpec.scala:31-69`.

extern crate fraktor_actor;

use std::sync::Arc;

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  adapter::typed::TypedActorRefOps,
  behavior::Behaviors,
  pubsub::topic::{Topic, TopicCommand, TopicStats},
};
use fraktor_stream_kernel::kernel::{
  actor_interop::CompletionStrategy,
  attributes::Attributes,
  dsl::{Flow, Sink, Source},
  error::StreamError,
  graph_ops::GraphDsl,
  materializer::StreamMaterializer,
  operators::OverflowStrategy,
  traversal::{Keep, NotUsed},
};
use fraktor_stream_testkit::testkit::{TestSink, TestSubscriber};
use fraktor_stream_typed_kernel::{
  actor_sink::ActorSink, actor_source::ActorSource, materializer::TypedMaterializer, pub_sub::PubSub,
};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

#[derive(Clone, Debug, PartialEq)]
enum Pilot {
  Init(ActorRef<String>),
  Msg(ActorRef<String>, String),
  Complete,
  Failed(String),
}

fn with_streams(name: &str, test: impl FnOnce(&mut ActorTestKit, &StreamMaterializer)) {
  let mut kit = ActorTestKit::new(name);
  let materializer = TypedMaterializer::from_system(kit.system()).expect("materializer");
  test(&mut kit, materializer.stream_materializer());
  materializer.shutdown();
  kit.shutdown_test_kit();
}

fn settle(materializer: &StreamMaterializer) {
  materializer.supervisor().expect("supervisor").system().run_until_idle();
}

fn run_probe<T: Send + 'static, M: Send + 'static>(
  source: Source<T, M>,
  materializer: &StreamMaterializer,
) -> (M, Arc<TestSubscriber<T>>) {
  let running = source.to_mat(TestSink::probe(), |mat, probe| (mat, probe)).run(materializer);
  let running = running.expect("the stream runs");
  settle(materializer);
  running
}

fn texts(values: &[&str]) -> Vec<String> {
  values.iter().map(|&value| value.to_owned()).collect()
}

fn plain_source() -> Source<String, ActorRef<String>> {
  ActorSource::actor_ref(
    |message: &String| message == "complete",
    |message: &String| message.strip_prefix("fail ").map(StreamError::from_message),
    10,
    OverflowStrategy::DropBuffer,
  )
}

fn await_subscribers(kit: &ActorTestKit, topic: &ActorRef<TopicCommand<String>>, count: usize) {
  let probe = kit.create_test_probe::<TopicStats>();
  probe.await_assert_default(|| {
    topic.tell(Topic::get_topic_stats(probe.actor_ref().clone()));
    assert_eq!(probe.receive_message().local_subscriber_count(), count);
  });
}

// ActorSourceSinkSpec.scala:133-144, with an operator of `Source` behind the builder.
#[test]
fn actor_ref_source_composes_and_completes() {
  with_streams("DslActorRefSource", |_, materializer| {
    let source = plain_source().via(Flow::from_function(|text: String| text.to_uppercase()));
    let (actor, probe) = run_probe(source, materializer);
    probe.request(10);
    for message in ["one", "two", "complete"] {
      actor.tell(message.to_owned());
    }
    settle(materializer);
    probe.expect_next_n_elements(texts(&["ONE", "TWO"])).expect_complete();
  });
}

// ActorSourceSinkSpec.scala:146-155
#[test]
fn actor_ref_source_fails_the_stream() {
  with_streams("DslActorRefSourceFails", |_, materializer| {
    let (actor, probe) = run_probe(plain_source(), materializer);
    probe.request(1);
    actor.tell("fail boom".to_owned());
    settle(materializer);
    assert_eq!(probe.expect_error().to_string(), "boom");
  });
}

// `Source.actorRef` materializes a fresh reference for each run of one blueprint.
#[test]
fn actor_ref_source_gives_each_run_its_own_actor() {
  with_streams("DslActorRefSourceReuse", |_, materializer| {
    let source = plain_source();
    let (first, first_probe) = run_probe(source.clone(), materializer);
    let (second, second_probe) = run_probe(source, materializer);
    first_probe.request(1);
    second_probe.request(1);
    first.tell("first".to_owned());
    second.tell("second".to_owned());
    settle(materializer);
    first_probe.expect_next("first".to_owned()).cancel();
    second_probe.expect_next("second".to_owned()).cancel();
  });
}

// ActorSourceSinkSpec.scala:157-175
#[test]
fn backpressured_source_acknowledges_each_element() {
  with_streams("DslBackpressuredSource", |kit, materializer| {
    let acks = kit.create_test_probe::<String>();
    let source: Source<String, ActorRef<String>> = ActorSource::actor_ref_with_backpressure(
      acks.actor_ref().clone(),
      "ack".to_owned(),
      |message: &String| (message == "complete").then_some(CompletionStrategy::Draining),
      |_: &String| None,
    );
    let (actor, probe) = run_probe(source, materializer);
    probe.request(3);
    for message in ["one", "two"] {
      actor.tell(message.to_owned());
      settle(materializer);
      probe.expect_next(message.to_owned());
      assert_eq!(acks.receive_message(), "ack");
    }
    actor.tell("complete".to_owned());
    settle(materializer);
    probe.expect_complete();
  });
}

// `DefaultAttributes` (`Stages.scala:139-140`) name the actors, and the attributes of the returned `Source`
// name them anew (`ActorRefSource.scala:74`, `ActorRefBackpressureSource.scala:59-60`).
#[test]
fn the_name_of_a_source_reaches_its_actor() {
  with_streams("DslSourceNames", |kit, materializer| {
    let acks = kit.create_test_probe::<String>();
    let acknowledged = ActorSource::actor_ref_with_backpressure::<String, String>(
      acks.actor_ref().clone(),
      "ack".to_owned(),
      |_| None,
      |_| None,
    );
    for (source, name) in [
      (plain_source(), "actorRefSource"),
      (plain_source().named("orders"), "orders"),
      (plain_source().with_attributes(Attributes::name("bills")), "bills"),
      (acknowledged.clone(), "actorRefWithBackpressureSource"),
      (acknowledged.named("jobs"), "jobs"),
    ] {
      let (actor, probe) = run_probe(source, materializer);
      let path = actor.to_classic().expect("a classic actor").path().to_string();
      assert!(path.contains(name), "{path} does not contain {name}");
      probe.cancel();
      settle(materializer);
    }
  });
}

fn outlet_wired_twice(source: &Source<String, ActorRef<String>>) -> String {
  let mut builder = GraphDsl::new();
  let (outlet, _) = source.graph().add_to(&mut builder).expect("source");
  let (first, _) = Sink::<String, _>::ignore().graph().add_to(&mut builder).expect("sink");
  let (second, _) = Sink::<String, _>::ignore().graph().add_to(&mut builder).expect("sink");
  builder.connect(outlet, first).expect("a free outlet");
  builder.connect(outlet, second).expect_err("a wired outlet").to_string()
}

fn inlet_wired_twice(sink: &Sink<String, NotUsed>) -> String {
  let mut builder = GraphDsl::new();
  let (inlet, _) = sink.graph().add_to(&mut builder).expect("sink");
  let (first, _) = Source::<String>::never().graph().add_to(&mut builder).expect("source");
  let (second, _) = Source::<String>::never().graph().add_to(&mut builder).expect("source");
  builder.connect(first, inlet).expect("a free inlet");
  builder.connect(second, inlet).expect_err("a wired inlet").to_string()
}

// The ports are those of `ActorRefSource.scala:42`, `ActorRefBackpressureSource.scala:39`,
// `ActorRefSinkStage.scala:33` and `ActorRefBackpressureSinkStage.scala:37`.
#[test]
fn a_port_has_the_name_of_pekko() {
  let acknowledged =
    ActorSource::actor_ref_with_backpressure::<String, String>(ActorRef::ignore(), String::new(), |_| None, |_| None);
  let plain = ActorSink::actor_ref(ActorRef::ignore(), String::new(), |error| error.to_string());
  let acknowledging = ActorSink::actor_ref_with_backpressure::<String, String, String>(
    ActorRef::ignore(),
    |_, text| text,
    |_| String::new(),
    None,
    String::new(),
    |error| error.to_string(),
  );
  assert_eq!(outlet_wired_twice(&plain_source()), "[actorRefSource.out] is already connected");
  assert_eq!(outlet_wired_twice(&acknowledged), "[actorRefSource.out] is already connected");
  assert_eq!(inlet_wired_twice(&plain), "[ActorRefSink.in] is already connected");
  assert_eq!(inlet_wired_twice(&acknowledging), "[ActorRefBackpressureSink.in] is already connected");
}

// ActorSourceSinkSpec.scala:41-55
#[test]
fn actor_ref_sink_sends_the_elements_and_the_end() {
  with_streams("DslActorRefSink", |kit, materializer| {
    let target = kit.create_test_probe::<String>();
    let sink: Sink<String, NotUsed> =
      ActorSink::actor_ref(target.actor_ref().clone(), "DONE".to_owned(), |error| format!("FAILED: {error}"));
    Source::from_vec(texts(&["one", "two"])).run_with(&sink, materializer).expect("the stream runs");
    settle(materializer);
    assert_eq!(target.receive_messages(3), texts(&["one", "two", "DONE"]));
    Source::failed(StreamError::from_message("boom")).run_with(&sink, materializer).expect("the stream runs");
    settle(materializer);
    assert_eq!(target.receive_message(), "FAILED: boom");
  });
}

fn verify_acknowledged_sink(name: &str, ack: Option<String>) {
  with_streams(name, |kit, materializer| {
    let seen = kit.create_test_probe::<Pilot>();
    let report = seen.actor_ref().clone();
    let pilot = kit.spawn(Behaviors::receive_message(move |message: Pilot| {
      if let Pilot::Init(ack_to) | Pilot::Msg(ack_to, _) = &message {
        ack_to.tell("ACK".to_owned());
      }
      report.tell(message);
      Behaviors::same()
    }));
    let sink: Sink<String, NotUsed> =
      ActorSink::actor_ref_with_backpressure(pilot, Pilot::Msg, Pilot::Init, ack, Pilot::Complete, |error| {
        Pilot::Failed(error.to_string())
      });
    Source::from_vec(texts(&["Dabu!", "Swobu!"])).run_with(&sink, materializer).expect("the stream runs");
    settle(materializer);
    assert!(matches!(seen.receive_message(), Pilot::Init(_)));
    for expected in ["Dabu!", "Swobu!"] {
      assert!(matches!(seen.receive_message(), Pilot::Msg(_, text) if text == expected));
    }
    assert_eq!(seen.receive_message(), Pilot::Complete);
  });
}

// ActorSourceSinkSpec.scala:57-92 and 94-129
#[test]
fn backpressured_sink_follows_the_protocol() {
  verify_acknowledged_sink("DslBackpressuredSink", Some("ACK".to_owned()));
  verify_acknowledged_sink("DslBackpressuredSinkAnyAck", None);
}

// A flow in front of the sink and the source of another builder behind it.
#[test]
fn a_source_actor_feeds_a_sink_actor() {
  with_streams("DslActorToActor", |kit, materializer| {
    let target = kit.create_test_probe::<usize>();
    let sink = ActorSink::actor_ref(target.actor_ref().clone(), 100, |_| 200);
    let lengths: Sink<String, NotUsed> = Flow::from_function(|text: String| text.len()).to_mat(sink, Keep::right);
    let actor = plain_source().to(lengths).run(materializer).expect("the stream runs");
    for message in ["one", "three", "complete"] {
      actor.tell(message.to_owned());
    }
    settle(materializer);
    assert_eq!(target.receive_messages(3), [3, 5, 100]);
  });
}

// PubSubSpec.scala:31-69, with the source and the sink on one topic.
#[test]
fn pub_sub_source_and_sink_share_a_topic() {
  with_streams("DslPubSub", |kit, materializer| {
    let topic = kit.spawn(Topic::create::<String>("dsl-topic"));
    let source: Source<String, NotUsed> = PubSub::source(topic.clone(), 100, OverflowStrategy::Fail);
    let sink: Sink<String, NotUsed> = PubSub::sink(topic.clone());
    let (NotUsed, first) = run_probe(source.clone(), materializer);
    let (NotUsed, second) = run_probe(source, materializer);
    first.request(2);
    second.request(2);
    await_subscribers(kit, &topic, 2);
    Source::from_vec(texts(&["one", "two"])).run_with(&sink, materializer).expect("the stream runs");
    settle(materializer);
    first.expect_next_n_elements(texts(&["one", "two"])).cancel();
    second.expect_next_n_elements(texts(&["one", "two"])).cancel();
    settle(materializer);
    await_subscribers(kit, &topic, 0);
  });
}

// `PubSub.source` subscribes in `mapMaterializedValue` (`PubSub.scala:52-55`): once for each run, and not before.
#[test]
fn pub_sub_source_subscribes_only_when_it_runs() {
  with_streams("DslPubSubLazy", |kit, materializer| {
    let topic = kit.create_test_probe::<TopicCommand<String>>();
    let source = PubSub::source(topic.actor_ref().clone(), 1, OverflowStrategy::DropHead);
    topic.expect_no_message();
    let (NotUsed, probe) = run_probe(source, materializer);
    drop(topic.receive_message());
    topic.expect_no_message();
    probe.cancel();
  });
}
