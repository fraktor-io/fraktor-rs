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
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Checks the actors and stream blueprints of the `stream_typed_interop` example.

use std::{
  fmt::Debug,
  sync::{Arc, Mutex, MutexGuard},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{
  actor::{actor_system::configuration::LoggingSettings, logging::LogLevel, setup::ActorSystemSetup},
  timing::timeout::Timeout,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::Behaviors,
  pubsub::topic::{Topic, TopicCommand, TopicStats},
};
use fraktor_examples::stream_typed_interop::{
  acknowledged_sink, ask_flow, ask_with_status_flow, feeder_source, message_sink, message_source, receiver, replier,
  report_to, status_replier, stream_feeder, topic_sink, topic_source, Ack, AckProtocol, Asking, Emitted, FeederEvent,
  Protocol, Reply,
};
use fraktor_stream_kernel::kernel::{
  boundary::{Subscriber, Subscription},
  dsl::{Flow, Sink, Source},
  error::{BufferOverflowError, StreamError, WatchedActorTerminatedError},
  io::IllegalArgumentError,
  materializer::StreamMaterializer,
  operators::{sink::SinkCompletion, OverflowStrategy},
  traversal::Keep,
};
use fraktor_stream_typed::StreamTypedBundle;
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, test_probe::TestProbe};

/// The probes dilate this limit.
const LIMIT: Duration = Duration::from_secs(5);

#[derive(Default)]
struct Received {
  subscription: Option<Arc<dyn Subscription>>,
  elements: Vec<String>,
  end: Option<Result<(), StreamError>>,
}

/// A subscriber that receives only the elements that the test requests.
#[derive(Default)]
struct DemandSubscriber(Mutex<Received>);

impl DemandSubscriber {
  fn sink() -> Sink<String, Arc<Self>> {
    Sink::from_subscriber_factory(|| {
      let subscriber = Arc::new(Self::default());
      (subscriber.clone(), subscriber)
    })
  }

  fn received(&self) -> MutexGuard<'_, Received> {
    self.0.lock().expect("no test panicked with the lock")
  }

  fn subscription(&self) -> Arc<dyn Subscription> {
    self.received().subscription.clone().expect("the stream has subscribed")
  }

  fn request(&self, count: i64) {
    self.subscription().request(count).expect("a valid demand");
  }

  fn cancel(&self) {
    self.subscription().cancel().expect("a running stream");
  }

  fn elements(&self) -> Vec<String> {
    self.received().elements.clone()
  }

  fn is_completed(&self) -> bool {
    matches!(self.received().end, Some(Ok(())))
  }

  fn failure(&self) -> StreamError {
    self.received().end.clone().expect("the stream has ended").expect_err("the stream has failed")
  }
}

impl Subscriber<String> for DemandSubscriber {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    self.received().subscription = Some(subscription);
    Ok(())
  }

  fn on_next(&self, element: String) -> Result<(), StreamError> {
    self.received().elements.push(element);
    Ok(())
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    self.received().end = Some(Err(error));
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    self.received().end = Some(Ok(()));
    Ok(())
  }
}

fn with_streams(name: &str, test: impl FnOnce(&ActorTestKit, &StreamMaterializer)) {
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
  let mut kit = ActorTestKit::with_setup(name, setup);
  let materializer = StreamTypedBundle::system_materializer(kit.system()).expect("the materializer starts");
  test(&kit, materializer.stream_materializer());
  materializer.shutdown();
  kit.shutdown_test_kit();
}

/// Runs the actors on this thread until they have no more work.
///
/// A `TestProbe` does this while it waits, but a [`DemandSubscriber`] does not run the actors.
fn settle(streams: &StreamMaterializer) {
  streams.supervisor().expect("a running materializer has a supervisor").system().run_until_idle();
}

fn dilated(kit: &ActorTestKit, duration: Duration) -> Timeout {
  Timeout::new(kit.test_kit_settings().dilated(duration))
}

fn texts(values: &[&str]) -> Vec<String> {
  values.iter().map(|&value| value.to_owned()).collect()
}

/// Waits for the end of the stream and returns its failure.
fn end_of<M: Debug + Send + 'static>(probe: &TestProbe<M>, end: &SinkCompletion) -> Option<StreamError> {
  probe.await_assert_within(LIMIT, || assert!(end.is_completed(), "the stream has not ended"));
  end.value().and_then(Result::err)
}

fn await_subscribers(kit: &ActorTestKit, topic: &ActorRef<TopicCommand<String>>, count: usize) {
  let stats = kit.create_test_probe::<TopicStats>();
  stats.await_assert_within(LIMIT, || {
    topic.tell(Topic::get_topic_stats(stats.actor_ref().clone()));
    assert_eq!(stats.receive_message().local_subscriber_count(), count);
  });
}

#[test]
fn actor_source_emits_messages_until_the_completion_message() {
  with_streams("InteropSource", |kit, streams| {
    let output = kit.create_test_probe::<String>();
    let graph = message_source(8, OverflowStrategy::Fail)
      .expect("a supported strategy")
      .to_mat(report_to(output.actor_ref().clone()), Keep::both);
    let (source, end) = graph.run(streams).expect("the stream runs");

    source.tell(Protocol::Message("one".to_owned()));
    source.tell(Protocol::Message("two".to_owned()));
    source.tell(Protocol::Complete);

    assert_eq!(output.receive_messages_within(2, LIMIT), texts(&["one", "two"]));
    assert!(end_of(&output, &end).is_none());
  });
}

#[test]
fn actor_source_fails_the_stream_with_the_error_of_the_failure_message() {
  with_streams("InteropSourceFail", |kit, streams| {
    let output = kit.create_test_probe::<String>();
    let graph = message_source(8, OverflowStrategy::Fail)
      .expect("a supported strategy")
      .to_mat(report_to(output.actor_ref().clone()), Keep::both);
    let (source, end) = graph.run(streams).expect("the stream runs");

    source.tell(Protocol::Fail(StreamError::from_message("boom!")));

    assert_eq!(end_of(&output, &end).expect("a failure").to_string(), "boom!");
  });
}

#[test]
fn actor_source_fails_the_stream_when_its_buffer_overflows() {
  with_streams("InteropSourceOverflow", |_, streams| {
    let graph = message_source(2, OverflowStrategy::Fail)
      .expect("a supported strategy")
      .to_mat(DemandSubscriber::sink(), Keep::both);
    let (source, downstream) = graph.run(streams).expect("the stream runs");
    settle(streams);

    for number in 1..=3 {
      source.tell(Protocol::Message(number.to_string()));
    }
    settle(streams);

    let error = downstream.failure();
    assert!(error.downcast_ref::<BufferOverflowError>().is_some(), "{error:?}");
  });
}

#[test]
fn actor_source_drops_the_oldest_message_when_told_to() {
  with_streams("InteropSourceDropHead", |_, streams| {
    let graph = message_source(2, OverflowStrategy::DropHead)
      .expect("a supported strategy")
      .to_mat(DemandSubscriber::sink(), Keep::both);
    let (source, downstream) = graph.run(streams).expect("the stream runs");
    settle(streams);

    for number in 1..=3 {
      source.tell(Protocol::Message(number.to_string()));
    }
    source.tell(Protocol::Complete);
    settle(streams);

    downstream.request(3);
    settle(streams);
    assert_eq!(downstream.elements(), texts(&["2", "3"]));
    assert!(downstream.is_completed(), "the stream has not completed");
  });
}

#[test]
fn feeder_sends_each_element_after_the_previous_one_is_emitted() {
  with_streams("InteropFeeder", |kit, streams| {
    let output = kit.create_test_probe::<String>();
    let feeder = kit.spawn(stream_feeder(streams.clone(), output.actor_ref().clone(), 5));

    assert_eq!(output.receive_messages_within(6, LIMIT), texts(&["first", "0", "1", "2", "3", "4"]));
    output.expect_terminated_within(&feeder, LIMIT);
  });
}

#[test]
fn feeder_source_fails_when_an_element_arrives_before_the_acknowledgement() {
  with_streams("InteropFeederProtocol", |kit, streams| {
    let acks = kit.create_test_probe::<Emitted>();
    let graph = feeder_source(acks.actor_ref().clone()).to_mat(DemandSubscriber::sink(), Keep::both);
    let (source, downstream) = graph.run(streams).expect("the stream runs");
    settle(streams);

    source.tell(FeederEvent::Element("first".to_owned()));
    source.tell(FeederEvent::Element("too early".to_owned()));
    settle(streams);

    let error = downstream.failure().to_string();
    assert!(error.contains("Received new element before ack was signaled back"), "{error}");
    acks.expect_no_message();
  });
}

#[test]
fn feeder_source_fails_with_the_error_of_the_feeder() {
  with_streams("InteropFeederFail", |kit, streams| {
    let acks = kit.create_test_probe::<Emitted>();
    let output = kit.create_test_probe::<String>();
    let graph = feeder_source(acks.actor_ref().clone()).to_mat(report_to(output.actor_ref().clone()), Keep::both);
    let (source, end) = graph.run(streams).expect("the stream runs");

    source.tell(FeederEvent::Element("first".to_owned()));
    assert_eq!(acks.receive_message_within(LIMIT), Emitted);
    source.tell(FeederEvent::FailureOccurred(StreamError::from_message("feeder failed")));

    assert_eq!(end_of(&output, &end).expect("a failure").to_string(), "feeder failed");
  });
}

#[test]
fn actor_sink_sends_the_elements_and_the_end_of_the_stream() {
  with_streams("InteropSink", |kit, streams| {
    let output = kit.create_test_probe::<String>();
    let sink = message_sink(kit.spawn(receiver(output.actor_ref().clone())));
    let message = Protocol::Message("msg1".to_owned());

    Source::single(message.clone()).run_with(&sink, streams).expect("the stream runs");
    assert_eq!(output.receive_messages_within(2, LIMIT), texts(&["message msg1", "complete"]));

    let failing = Source::from_vec_then_fail(vec![message], StreamError::from_message("boom!"));
    failing.run_with(&sink, streams).expect("the stream runs");
    assert_eq!(output.receive_messages_within(2, LIMIT), texts(&["message msg1", "fail boom!"]));
  });
}

#[test]
fn acknowledged_sink_waits_for_each_acknowledgement() {
  with_streams("InteropSinkAck", |kit, streams| {
    let target = kit.create_test_probe::<AckProtocol>();
    let source = Source::from_vec(texts(&["msg1", "msg2"]));
    source.run_with(&acknowledged_sink(target.actor_ref().clone()), streams).expect("the stream runs");

    let AckProtocol::Init(ack_to) = target.receive_message_within(LIMIT) else {
      panic!("the stream opens with Init");
    };
    target.expect_no_message();
    ack_to.tell(Ack);

    let AckProtocol::Message(ack_to, text) = target.receive_message_within(LIMIT) else {
      panic!("the first element follows the first Ack");
    };
    assert_eq!(text, "msg1");
    target.expect_no_message();
    ack_to.tell(Ack);

    let AckProtocol::Message(ack_to, text) = target.receive_message_within(LIMIT) else {
      panic!("the second element follows the second Ack");
    };
    assert_eq!(text, "msg2");
    ack_to.tell(Ack);
    let end = target.receive_message_within(LIMIT);
    assert!(matches!(end, AckProtocol::Complete), "{end:?}");
  });
}

#[test]
fn ask_flow_emits_the_replies_in_the_order_of_the_questions() {
  with_streams("InteropAsk", |kit, streams| {
    let output = kit.create_test_probe::<String>();
    let asked = ask_flow(&kit.spawn(replier()), dilated(kit, LIMIT)).expect("the flow is built");
    let numbers = Source::from_vec((1..=50).map(|number| number.to_string()).collect());
    let replies = numbers.via(asked).via(Flow::from_function(|Reply(text)| text));
    let end = replies.run_with(&report_to(output.actor_ref().clone()), streams).expect("the stream runs");

    let expected: Vec<_> = (1..=50).map(|number| format!("{number}!!!")).collect();
    assert_eq!(output.receive_messages_within(50, LIMIT), expected);
    assert!(end_of(&output, &end).is_none());
  });
}

#[test]
fn ask_flow_fails_when_the_actor_does_not_reply() {
  with_streams("InteropAskTimeout", |kit, streams| {
    let output = kit.create_test_probe::<Reply>();
    let silent = kit.spawn(Behaviors::ignore::<Asking>());
    let asked = ask_flow(&silent, dilated(kit, Duration::from_millis(10))).expect("the flow is built");
    let replies = Source::single("nope".to_owned()).via(asked);
    let end = replies.run_with(&Sink::ignore(), streams).expect("the stream runs");

    let error = end_of(&output, &end).expect("a failure").to_string();
    assert!(error.starts_with("Ask timed out on [Actor"), "{error}");
  });
}

#[test]
fn ask_flow_fails_when_the_actor_stops() {
  with_streams("InteropAskTerminated", |kit, streams| {
    let target = kit.spawn(replier());
    let asked = ask_flow(&target, dilated(kit, LIMIT)).expect("the flow is built");
    let graph = message_source(8, OverflowStrategy::Fail)
      .expect("a supported strategy")
      .via(asked)
      .via(Flow::from_function(|Reply(text)| text))
      .to_mat(DemandSubscriber::sink(), Keep::both);
    let (_source, downstream) = graph.run(streams).expect("the stream runs");
    settle(streams);

    target.tell(Asking("TERMINATE".to_owned(), ActorRef::ignore()));
    settle(streams);

    let error = downstream.failure();
    assert!(error.downcast_ref::<WatchedActorTerminatedError>().is_some(), "{error:?}");
    assert!(error.to_string().starts_with("Actor watched by [ask()] has terminated!"), "{error}");
  });
}

#[test]
fn ask_with_status_flow_unwraps_successes_and_fails_with_the_first_error() {
  with_streams("InteropAskStatus", |kit, streams| {
    let output = kit.create_test_probe::<String>();
    let asked = ask_with_status_flow(&kit.spawn(status_replier()), dilated(kit, LIMIT)).expect("the flow is built");
    let answers = Source::from_vec(texts(&["hello", "", "unreachable"])).via(asked);
    let end = answers.run_with(&report_to(output.actor_ref().clone()), streams).expect("the stream runs");

    assert_eq!(output.receive_message_within(LIMIT), "hello!!!");
    assert_eq!(end_of(&output, &end).expect("a failure").to_string(), "empty question");
    output.expect_no_message();
  });
}

#[test]
fn topic_connects_a_publishing_stream_with_a_subscribed_stream() {
  with_streams("InteropPubSub", |kit, streams| {
    let topic = kit.spawn(Topic::create::<String>("my-topic"));
    let subscribed = topic_source(topic.clone(), 100, OverflowStrategy::Fail).expect("a supported strategy");
    let downstream = subscribed.run_with(&DemandSubscriber::sink(), streams).expect("the stream runs");
    settle(streams);
    await_subscribers(kit, &topic, 1);

    Source::single("published".to_owned()).run_with(&topic_sink(topic.clone()), streams).expect("the stream runs");
    downstream.request(1);
    settle(streams);
    assert_eq!(downstream.elements(), texts(&["published"]));

    downstream.cancel();
    await_subscribers(kit, &topic, 0);
  });
}

fn assert_backpressure_is_refused(error: &StreamError) {
  let expected = IllegalArgumentError::requirement_failed("Backpressure overflowStrategy not supported");
  assert_eq!(error.downcast_ref::<IllegalArgumentError>(), Some(&expected), "got: {error}");
}

#[test]
fn message_source_refuses_the_backpressure_strategy() {
  let error = message_source(8, OverflowStrategy::Backpressure).err().expect("an unsupported strategy");
  assert_backpressure_is_refused(&error);
}

#[test]
fn topic_source_refuses_the_backpressure_strategy_without_a_subscription() {
  with_streams("TopicBackpressure", |kit, _| {
    let topic = kit.spawn(Topic::create::<String>("refused-topic"));
    let error = topic_source(topic.clone(), 8, OverflowStrategy::Backpressure).err().expect("an unsupported strategy");
    assert_backpressure_is_refused(&error);
    await_subscribers(kit, &topic, 0);
  });
}
