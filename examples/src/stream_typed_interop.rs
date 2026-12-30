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

//! Actors and stream blueprints that connect typed actors with streams.
//!
//! `ActorSource`, `ActorSink` and `PubSub` build a `SourceStage` or a `SinkStage`. The private
//! `SourceOf` and `SinkOf` turn them into a [`Source`] and a [`Sink`], which is what Pekko returns.
//!
//! Origin:
//! Apache Pekko v2.0.0
//! - `stream-typed/src/test/scala/docs/org/apache/pekko/stream/typed/ActorSourceSinkExample.scala`
//!   (`#actor-source-ref` 26-54, `#actor-source-with-backpressure` 59-127, `#actor-sink-ref` 135-152,
//!   `#actor-sink-ref-with-backpressure` 161-187)
//! - `stream-typed/src/test/scala/docs/scaladsl/ActorFlowSpec.scala`
//!   (`#ask-actor` 36-42 and 155-161, `#ask` 163-175, `askWithStatus` 100-110 and 125-137)
//! - `stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/PubSubSpec.scala:31-68`

mod ack;
mod ack_protocol;
mod asking;
mod asking_with_status;
mod emitted;
mod feeder_event;
mod protocol;
mod reply;
mod sink_of;
mod source_of;

pub use ack::Ack;
pub use ack_protocol::AckProtocol;
pub use asking::Asking;
pub use asking_with_status::AskingWithStatus;
pub use emitted::Emitted;
pub use feeder_event::FeederEvent;
use fraktor_actor_kernel::kernel::pattern::StatusReply;
use fraktor_actor_kernel::kernel::timing::timeout::Timeout;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behavior, Behaviors},
  pubsub::topic::TopicCommand,
};
use fraktor_stream_kernel::kernel::{
  actor_interop::CompletionStrategy,
  dsl::{Flow, Sink, Source},
  error::StreamError,
  graph_ops::GraphFragment,
  io::IllegalArgumentError,
  materializer::StreamMaterializer,
  operators::{
    sink::{ForeachSink, SinkCompletion},
    MapStage, OverflowStrategy, SinkStage, SourceStage,
  },
  traversal::NotUsed,
};
use fraktor_stream_typed_kernel::{
  actor_flow::ActorFlow, actor_sink::ActorSink, actor_source::ActorSource, pub_sub::PubSub,
};
pub use protocol::Protocol;
pub use reply::Reply;
use sink_of::SinkOf;
use source_of::SourceOf;

/// The number of questions `ActorFlow` keeps in flight by default (`ActorFlow.scala:106`).
const DEFAULT_PARALLELISM: i32 = 2;

fn source_of<T: Send + 'static, S: SourceStage>(stage: S) -> Source<T, S::Mat> {
  Source::from_graph(GraphFragment::from_stage(SourceOf::new(stage)))
}

fn sink_of<T: Send + 'static, S: SinkStage>(stage: S) -> Sink<T, S::Mat> {
  Sink::from_graph(GraphFragment::from_stage(SinkOf::new(stage)))
}

/// Keeps the element that `element` finds in a message.
///
/// The matchers of the source consume every other message, so one that arrives here fails the stream.
fn elements<M: Send + 'static>(element: impl Fn(M) -> Option<String> + Send + Sync + 'static) -> MapStage<M, String> {
  MapStage::try_new(move |message| {
    element(message).ok_or_else(|| StreamError::from_message("a control message reached the stream"))
  })
}

/// Refuses a strategy that the constructors of the sources would answer with a panic (`Source.scala:759`).
///
/// The verdict is [`fits_actor_ref_source`](fraktor_stream_domain::buffering::OverflowStrategyKind::fits_actor_ref_source).
fn require_no_backpressure(overflow_strategy: OverflowStrategy) -> Result<(), StreamError> {
  if !overflow_strategy.kind().fits_actor_ref_source() {
    let error = IllegalArgumentError::requirement_failed("Backpressure overflowStrategy not supported");
    return Err(StreamError::from_error(error));
  }
  Ok(())
}

/// Sends each element to `output`, and materializes the end of the stream (`Sink.foreach`).
#[must_use]
pub fn report_to(output: ActorRef<String>) -> Sink<String, SinkCompletion> {
  sink_of(ForeachSink::new(move |element| output.tell(element)))
}

/// Emits the text of each [`Protocol::Message`] sent to the materialized actor (`#actor-source-ref`).
///
/// # Errors
///
/// Returns an [`IllegalArgumentError`], as a [`StreamError`], if `overflow_strategy` is
/// [`OverflowStrategy::Backpressure`], which an actor cannot follow.
pub fn message_source(
  buffer_size: u32,
  overflow_strategy: OverflowStrategy,
) -> Result<Source<String, ActorRef<Protocol>>, StreamError> {
  require_no_backpressure(overflow_strategy)?;
  let source = ActorSource::actor_ref(
    |message| matches!(message, Protocol::Complete),
    |message| match message {
      | Protocol::Fail(error) => Some(error.clone()),
      | _ => None,
    },
    buffer_size,
    overflow_strategy,
  );
  Ok(source_of(source).via_stage(elements(|message| match message {
    | Protocol::Message(text) => Some(text),
    | _ => None,
  })))
}

/// Emits the text of each [`FeederEvent::Element`], and sends [`Emitted`] to `ack_to` for each one
/// (`#actor-source-with-backpressure`).
#[must_use]
pub fn feeder_source(ack_to: ActorRef<Emitted>) -> Source<String, ActorRef<FeederEvent>> {
  let source = ActorSource::actor_ref_with_backpressure(
    ack_to,
    Emitted,
    |event| matches!(event, FeederEvent::ReachedEnd).then_some(CompletionStrategy::Draining),
    |event| match event {
      | FeederEvent::FailureOccurred(error) => Some(error.clone()),
      | _ => None,
    },
  );
  source_of(source).via_stage(elements(|event| match event {
    | FeederEvent::Element(content) => Some(content),
    | _ => None,
  }))
}

/// Feeds `first` and then the numbers below `count` into a stream that ends in `output`
/// (`StreamFeeder` of `#actor-source-with-backpressure`).
///
/// The actor sends the next element only after [`Emitted`] arrives. It stops when the stream cannot
/// start.
#[must_use]
pub fn stream_feeder(materializer: StreamMaterializer, output: ActorRef<String>, count: u32) -> Behavior<Emitted> {
  Behaviors::setup(move |ctx| {
    let graph = feeder_source(ctx.self_ref()).to(report_to(output.clone()));
    match graph.run(&materializer) {
      | Ok(stream) => {
        stream.tell(FeederEvent::Element("first".to_owned()));
        feed(stream, 0, count)
      },
      | Err(error) => {
        ctx.log().error(&format!("the stream did not start: {error}"));
        Behaviors::stopped()
      },
    }
  })
}

fn feed(stream: ActorRef<FeederEvent>, next: u32, count: u32) -> Behavior<Emitted> {
  Behaviors::receive_message(move |Emitted| {
    if next < count {
      stream.tell(FeederEvent::Element(next.to_string()));
      feed(stream.clone(), next + 1, count)
    } else {
      stream.tell(FeederEvent::ReachedEnd);
      Behaviors::stopped()
    }
  })
}

/// Sends each element to `target`, and then [`Protocol::Complete`] or [`Protocol::Fail`]
/// (`#actor-sink-ref`).
#[must_use]
pub fn message_sink(target: ActorRef<Protocol>) -> Sink<Protocol, NotUsed> {
  sink_of(ActorSink::actor_ref(target, Protocol::Complete, Protocol::Fail))
}

/// Sends an element to `target` only after `target` acknowledged the previous message
/// (`#actor-sink-ref-with-backpressure`).
#[must_use]
pub fn acknowledged_sink(target: ActorRef<AckProtocol>) -> Sink<String, NotUsed> {
  sink_of(ActorSink::actor_ref_with_backpressure(
    target,
    AckProtocol::Message,
    AckProtocol::Init,
    Some(Ack),
    AckProtocol::Complete,
    AckProtocol::Fail,
  ))
}

/// Reports each message of [`message_sink`] to `output`.
#[must_use]
pub fn receiver(output: ActorRef<String>) -> Behavior<Protocol> {
  Behaviors::receive_message(move |message| {
    output.tell(match message {
      | Protocol::Message(text) => format!("message {text}"),
      | Protocol::Complete => "complete".to_owned(),
      | Protocol::Fail(error) => format!("fail {error}"),
    });
    Behaviors::same()
  })
}

/// Reports each message of [`acknowledged_sink`] to `output`, and acknowledges it.
#[must_use]
pub fn acknowledging_receiver(output: ActorRef<String>) -> Behavior<AckProtocol> {
  Behaviors::receive_message(move |message| {
    match message {
      | AckProtocol::Init(ack_to) => {
        output.tell("init".to_owned());
        ack_to.tell(Ack);
      },
      | AckProtocol::Message(ack_to, text) => {
        output.tell(format!("message {text}"));
        ack_to.tell(Ack);
      },
      | AckProtocol::Complete => output.tell("complete".to_owned()),
      | AckProtocol::Fail(error) => output.tell(format!("fail {error}")),
    }
    Behaviors::same()
  })
}

/// Answers each question with the question and `!!!`, and stops at `TERMINATE` (`#ask-actor`).
#[must_use]
pub fn replier() -> Behavior<Asking> {
  Behaviors::receive_message(|Asking(question, reply_to)| {
    if question == "TERMINATE" {
      return Behaviors::stopped();
    }
    reply_to.tell(Reply(format!("{question}!!!")));
    Behaviors::same()
  })
}

/// Answers each question with a success, but an empty question with an error.
#[must_use]
pub fn status_replier() -> Behavior<AskingWithStatus> {
  Behaviors::receive_message(|AskingWithStatus(question, reply_to)| {
    reply_to.tell(if question.is_empty() {
      StatusReply::error_message("empty question")
    } else {
      StatusReply::success(format!("{question}!!!"))
    });
    Behaviors::same()
  })
}

/// Asks `target` about each element and emits the replies in the order of the elements (`#ask`).
///
/// # Errors
///
/// Returns the [`StreamError`] of [`ActorFlow::ask`].
pub fn ask_flow(target: &ActorRef<Asking>, timeout: Timeout) -> Result<Flow<String, Reply, NotUsed>, StreamError> {
  ActorFlow::ask(DEFAULT_PARALLELISM, target, timeout, Asking).map(Flow::from_graph)
}

/// Asks `target` about each element, emits the values of the successes, and fails the stream with
/// the first error.
///
/// # Errors
///
/// Returns the [`StreamError`] of [`ActorFlow::ask_with_status`].
pub fn ask_with_status_flow(
  target: &ActorRef<AskingWithStatus>,
  timeout: Timeout,
) -> Result<Flow<String, String, NotUsed>, StreamError> {
  ActorFlow::ask_with_status(DEFAULT_PARALLELISM, target, timeout, AskingWithStatus).map(Flow::from_graph)
}

/// Emits what is published to `topic` after the subscription of each materialization.
///
/// # Errors
///
/// Returns an [`IllegalArgumentError`], as a [`StreamError`], if `overflow_strategy` is
/// [`OverflowStrategy::Backpressure`], which a topic cannot follow.
pub fn topic_source(
  topic: ActorRef<TopicCommand<String>>,
  buffer_size: u32,
  overflow_strategy: OverflowStrategy,
) -> Result<Source<String, NotUsed>, StreamError> {
  require_no_backpressure(overflow_strategy)?;
  Ok(source_of(PubSub::source(topic, buffer_size, overflow_strategy)))
}

/// Publishes each element to `topic`.
#[must_use]
pub fn topic_sink(topic: ActorRef<TopicCommand<String>>) -> Sink<String, NotUsed> {
  sink_of(PubSub::sink(topic))
}
