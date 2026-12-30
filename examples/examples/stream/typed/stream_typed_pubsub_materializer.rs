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

//! Streams over a typed `Topic`, and the lifetime of the materializers that run them.
//!
//! Teaches:
//! - `PubSub::source` subscribes a stream to a topic, and `PubSub::sink` publishes a stream to it
//! - `StreamTypedBundle::system_materializer` runs streams until it is shut down or the system ends
//! - `StreamTypedBundle::actor_materializer` runs streams that end with their actor
//! - A materializer that shuts down fails its running streams, and they leave the topic
//!
//! The actor and the streams live in `fraktor_examples::stream_typed_pubsub_materializer`, so this example
//! and its tests run the same code.
//!
//! Origin:
//! Apache Pekko v2.0.0
//! - `stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/PubSubSpec.scala:31-69`
//! - `stream-typed/src/test/scala/org/apache/pekko/stream/typed/scaladsl/MaterializerForTypedSpec.scala:40-78`
//!
//! Run:
//! `cargo run -p fraktor-examples --example stream_typed_pubsub_materializer`

use std::{
  io::{self, Write},
  sync::Arc,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  pubsub::topic::{Topic, TopicCommand, TopicStats},
};
use fraktor_examples::{
  run_example,
  stream_collecting_subscriber::CollectingSubscriber,
  stream_support::TypedActorRunner,
  stream_typed_pubsub_materializer::{headlines, news_desk, publish_to, subscriber_counter, CloseDesk},
};
use fraktor_stream_kernel::kernel::{
  dsl::Source,
  error::{AbruptTerminationError, StreamError},
  materializer::StreamMaterializer,
};
use fraktor_stream_typed::StreamTypedBundle;

type Reader = Arc<CollectingSubscriber<String>>;

fn stream_error(error: StreamError) -> io::Error {
  io::Error::other(error.to_string())
}

/// A topic, and the actor that reports how many subscribers it has.
struct Newsroom {
  runner: TypedActorRunner,
  topic: ActorRef<TopicCommand<String>>,
  counter: ActorRef<TopicStats>,
}

impl Newsroom {
  fn open() -> io::Result<Self> {
    let runner = TypedActorRunner::start("PubSubMaterializer", Arc::new(ChannelBoundary::new()))?;
    let topic = runner.spawn(Topic::create::<String>("headlines"), "headlines")?;
    let counter = runner.spawn(subscriber_counter(runner.output()), "subscriber-counter")?;
    Ok(Self { runner, topic, counter })
  }

  fn count_subscribers(&mut self, out: &mut dyn Write) -> io::Result<()> {
    self.runner.print(out, "topic")?;
    self.topic.tell(Topic::get_topic_stats(self.counter.clone()));
    self.runner.print(out, "topic")
  }

  fn publish(&mut self, streams: &StreamMaterializer, out: &mut dyn Write, texts: &[&str]) -> io::Result<()> {
    let news = Source::from_vec(texts.iter().map(|&text| text.to_owned()).collect());
    news.run_with(&publish_to(self.topic.clone()), streams).map_err(stream_error)?;
    self.runner.print(out, "publisher")
  }
}

/// The text of the failure names the actor that stopped, so only its kind is printed.
fn show(out: &mut dyn Write, name: &str, reader: &Reader) -> io::Result<()> {
  let state = match reader.end() {
    | None => "running".to_owned(),
    | Some(Ok(())) => "completed".to_owned(),
    | Some(Err(error)) if error.downcast_ref::<AbruptTerminationError>().is_some() => {
      "aborted by its materializer".to_owned()
    },
    | Some(Err(error)) => format!("failed: {error}"),
  };
  writeln!(out, "[{name}] read {:?}, {state}", reader.items())
}

fn run(out: &mut dyn Write) -> io::Result<()> {
  let mut room = Newsroom::open()?;
  let materializer = StreamTypedBundle::system_materializer(room.runner.system()).map_err(io::Error::other)?;
  let streams = materializer.stream_materializer();

  let (archive, desk) = (CollectingSubscriber::new(), CollectingSubscriber::new());
  headlines(room.topic.clone()).run_with(&archive.sink(), streams).map_err(stream_error)?;
  let actor = news_desk(room.topic.clone(), desk.sink(), StreamTypedBundle::actor_materializer, room.runner.output());
  let actor = room.runner.spawn(actor, "news-desk")?;
  room.count_subscribers(out)?;

  desk.request(i64::MAX).map_err(stream_error)?;
  room.publish(streams, out, &["rain", "wind", "snow"])?;
  show(out, "desk", &desk)?;
  // The archive did not ask in time, and its source kept only the two newest headlines.
  archive.request(i64::MAX).map_err(stream_error)?;
  room.runner.print(out, "archive")?;
  show(out, "archive", &archive)?;

  actor.tell(CloseDesk);
  room.count_subscribers(out)?;
  room.publish(streams, out, &["sun"])?;
  show(out, "desk", &desk)?;
  show(out, "archive", &archive)?;

  materializer.shutdown();
  room.count_subscribers(out)?;
  show(out, "archive", &archive)?;
  writeln!(out, "[materializer] shut down: {}", materializer.is_shutdown())?;

  room.runner.close()?;
  let refused = StreamTypedBundle::system_materializer(room.runner.system()).is_err();
  writeln!(out, "[system] terminated, refuses a new materializer: {refused}")
}

fn main() -> io::Result<()> {
  run_example(run)
}
