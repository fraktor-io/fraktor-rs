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

//! Typed actors and streams: `ActorSource`, `ActorSink`, `ActorFlow` and `PubSub`.
//!
//! Teaches:
//! - Sending messages into a stream through the `ActorRef` that `ActorSource` materializes, and
//!   ending the stream with a completion or a failure message
//! - Feeding a stream at its own pace: the feeder waits for an acknowledgement of each element
//! - Sending the elements and the end of a stream to an actor with `ActorSink`, with and without
//!   acknowledgements
//! - Asking an actor about each element with `ActorFlow`, and unwrapping `StatusReply`
//! - Subscribing a stream to a `Topic` and publishing a stream to it with `PubSub`
//!
//! The actors and stream blueprints live in `fraktor_examples::stream_typed_interop`, so this
//! example and its tests run the same code.
//!
//! Origin:
//! Apache Pekko v2.0.0
//! - `stream-typed/src/test/scala/docs/org/apache/pekko/stream/typed/ActorSourceSinkExample.scala`
//!   (`#actor-source-ref` 26-54, `#actor-source-with-backpressure` 59-127, `#actor-sink-ref` 135-152,
//!   `#actor-sink-ref-with-backpressure` 161-187)
//! - `stream-typed/src/test/scala/docs/scaladsl/ActorFlowSpec.scala`
//!   (`#ask-actor` 36-42 and 155-161, `#ask` 163-175, `askWithStatus` 100-110 and 125-137)
//! - `stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/PubSubSpec.scala:31-68`
//!
//! Run:
//! `cargo run -p fraktor-examples --example stream_typed_interop`

use std::{
  io::{self, Write},
  mem,
  sync::{Arc, Mutex},
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::configuration::LoggingSettings, logging::LogLevel, setup::ActorSystemSetup},
  timing::timeout::Timeout,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  behavior::{Behavior, Behaviors},
  pubsub::topic::Topic,
};
use fraktor_examples::{
  run_example,
  stream_typed_interop::{
    acknowledged_sink, acknowledging_receiver, ask_flow, ask_with_status_flow, message_sink, message_source, receiver,
    replier, report_to, status_replier, stream_feeder, topic_sink, topic_source, Protocol, Reply,
  },
};
use fraktor_stream_kernel::kernel::{
  dsl::{Flow, Source},
  error::StreamError,
  materializer::StreamMaterializer,
  operators::{sink::SinkCompletion, OverflowStrategy},
  traversal::Keep,
};
use fraktor_stream_typed::StreamTypedBundle;
use fraktor_stream_typed_kernel::materializer::TypedMaterializer;

const ASK_TIMEOUT: Duration = Duration::from_secs(30);

/// Runs the actors on this thread and keeps the lines they report.
struct Stage {
  system: ActorSystem<()>,
  materializer: TypedMaterializer,
  lines: Arc<Mutex<Vec<String>>>,
  output: ActorRef<String>,
}

impl Stage {
  fn start() -> io::Result<Self> {
    let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Off));
    let system =
      ActorSystem::with_setup(Behaviors::empty(), "StreamTypedInterop", Arc::new(ChannelBoundary::new()), setup);
    let materializer = StreamTypedBundle::system_materializer(&system).map_err(io::Error::other)?;
    let lines = Arc::new(Mutex::new(Vec::new()));
    let output = system.system_actor_of(recorder(Arc::clone(&lines)), "recorder").map_err(io::Error::other)?;
    Ok(Self { system, materializer, lines, output })
  }

  fn spawn<M: Send + 'static>(&self, behavior: Behavior<M>, name: &str) -> io::Result<ActorRef<M>> {
    self.system.system_actor_of(behavior, name).map_err(io::Error::other)
  }

  fn streams(&self) -> &StreamMaterializer {
    self.materializer.stream_materializer()
  }

  /// Runs the actors until they have no more work, and prints what they reported.
  fn print(&mut self, out: &mut dyn Write, section: &str) -> io::Result<()> {
    self.system.run_until_idle();
    let lines = mem::take(&mut *self.lines.lock().map_err(|_| io::Error::other("the lines are poisoned"))?);
    lines.iter().try_for_each(|line| writeln!(out, "[{section}] {line}"))
  }

  fn close(mut self) -> io::Result<()> {
    self.materializer.shutdown();
    self.system.close().map_err(io::Error::other)
  }
}

fn recorder(lines: Arc<Mutex<Vec<String>>>) -> Behavior<String> {
  Behaviors::receive_message(move |line| {
    if let Ok(mut lines) = lines.lock() {
      lines.push(line);
    }
    Behaviors::same()
  })
}

fn stream_error(error: StreamError) -> io::Error {
  io::Error::other(error.to_string())
}

fn describe(end: &SinkCompletion) -> String {
  match end.value() {
    | None => "running".to_owned(),
    | Some(Ok(())) => "completed".to_owned(),
    | Some(Err(error)) => format!("failed: {error}"),
  }
}

/// `#actor-source-ref`
fn actor_source(stage: &mut Stage, out: &mut dyn Write) -> io::Result<()> {
  let messages = message_source(8, OverflowStrategy::Fail).map_err(stream_error)?;
  let graph = messages.to_mat(report_to(stage.output.clone()), Keep::both);

  let (source, end) = graph.run(stage.streams()).map_err(stream_error)?;
  source.tell(Protocol::Message("msg1".to_owned()));
  source.tell(Protocol::Message("msg2".to_owned()));
  stage.print(out, "actor-source")?;
  source.tell(Protocol::Complete);
  stage.print(out, "actor-source")?;
  writeln!(out, "[actor-source] stream {}", describe(&end))?;

  let (source, end) = graph.run(stage.streams()).map_err(stream_error)?;
  source.tell(Protocol::Fail(StreamError::from_message("boom!")));
  stage.print(out, "actor-source")?;
  writeln!(out, "[actor-source] stream {}", describe(&end))
}

/// `#actor-source-with-backpressure`
fn actor_source_with_backpressure(stage: &mut Stage, out: &mut dyn Write) -> io::Result<()> {
  drop(stage.spawn(stream_feeder(stage.streams().clone(), stage.output.clone(), 5), "stream-feeder")?);
  stage.print(out, "actor-source-with-backpressure")
}

/// `#actor-sink-ref`
fn actor_sink(stage: &mut Stage, out: &mut dyn Write) -> io::Result<()> {
  let sink = message_sink(stage.spawn(receiver(stage.output.clone()), "receiver")?);
  let message = Protocol::Message("msg1".to_owned());
  Source::single(message.clone()).run_with(&sink, stage.streams()).map_err(stream_error)?;
  stage.print(out, "actor-sink")?;

  let failing = Source::from_vec_then_fail(vec![message], StreamError::from_message("boom!"));
  failing.run_with(&sink, stage.streams()).map_err(stream_error)?;
  stage.print(out, "actor-sink")
}

/// `#actor-sink-ref-with-backpressure`
fn actor_sink_with_backpressure(stage: &mut Stage, out: &mut dyn Write) -> io::Result<()> {
  let target = stage.spawn(acknowledging_receiver(stage.output.clone()), "acknowledging-receiver")?;
  let source = Source::from_vec(vec!["msg1".to_owned(), "msg2".to_owned()]);
  source.run_with(&acknowledged_sink(target), stage.streams()).map_err(stream_error)?;
  stage.print(out, "actor-sink-with-backpressure")
}

/// `#ask-actor` and `#ask`
fn actor_flow(stage: &mut Stage, out: &mut dyn Write) -> io::Result<()> {
  let timeout = Timeout::new(ASK_TIMEOUT);
  let asked = ask_flow(&stage.spawn(replier(), "replier")?, timeout).map_err(stream_error)?;
  let numbers = Source::from_vec((1..=3).map(|number| number.to_string()).collect());
  let replies = numbers.via(asked).via(Flow::from_function(|Reply(text)| text));
  let end = replies.run_with(&report_to(stage.output.clone()), stage.streams()).map_err(stream_error)?;
  stage.print(out, "actor-flow")?;
  writeln!(out, "[actor-flow] stream {}", describe(&end))?;

  let asked = ask_with_status_flow(&stage.spawn(status_replier(), "status-replier")?, timeout).map_err(stream_error)?;
  let questions = Source::from_vec(vec!["hello".to_owned(), String::new()]);
  let end = questions.via(asked).run_with(&report_to(stage.output.clone()), stage.streams()).map_err(stream_error)?;
  stage.print(out, "actor-flow-with-status")?;
  writeln!(out, "[actor-flow-with-status] stream {}", describe(&end))
}

/// `PubSub.source` and `PubSub.sink`
fn pub_sub(stage: &mut Stage, out: &mut dyn Write) -> io::Result<()> {
  let topic = stage.spawn(Topic::create::<String>("my-topic"), "my-topic")?;
  let subscribed = topic_source(topic.clone(), 100, OverflowStrategy::Fail).map_err(stream_error)?;
  subscribed.run_with(&report_to(stage.output.clone()), stage.streams()).map_err(stream_error)?;
  // The topic processes the subscription before the first element is published.
  stage.print(out, "pub-sub")?;

  let published = Source::from_vec(vec!["published 1".to_owned(), "published 2".to_owned()]);
  published.run_with(&topic_sink(topic), stage.streams()).map_err(stream_error)?;
  stage.print(out, "pub-sub")
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let mut stage = Stage::start()?;
  actor_source(&mut stage, out)?;
  actor_source_with_backpressure(&mut stage, out)?;
  actor_sink(&mut stage, out)?;
  actor_sink_with_backpressure(&mut stage, out)?;
  actor_flow(&mut stage, out)?;
  pub_sub(&mut stage, out)?;
  stage.close()
}

fn main() -> io::Result<()> {
  run_example(run)
}
