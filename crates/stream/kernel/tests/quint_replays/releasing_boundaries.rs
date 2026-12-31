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

//! Boundaries of a stream that hold a value of the user (`releasing_stages.rs`).

use std::{
  panic::{catch_unwind, AssertUnwindSafe},
  sync::{Arc, Mutex},
};

use fraktor_stream_kernel::kernel::{
  attributes::{Attributes, SubscriptionTimeoutMode},
  boundary::{FanoutPublisherBridge, Publisher, Subscriber, Subscription},
  dsl::{Sink, Source},
  error::StreamError,
  traversal::{Keep, NotUsed},
};

use super::{
  brittle_value::{Brittle, Value, PLAIN},
  port_user::Act,
  releasing_stages::Moves,
  single_value_release_mbt_test::Signal,
  single_value_stages::{failure, Stream},
};

type Shared<T> = Arc<Mutex<Option<T>>>;

fn take<T>(shared: &Mutex<Option<T>>) -> T {
  shared.lock().expect("a shared end").take().expect("the other end has come")
}

/// What a publisher of the user hears.
#[derive(Clone, Default)]
struct Ear(Arc<Mutex<Signal>>);

impl Ear {
  /// Nothing makes up for a panic.
  fn hears(&self, signal: Signal) {
    let mut heard = self.0.lock().expect("ear");
    if *heard != Signal::Panic {
      *heard = signal;
    }
  }

  /// Calls the stream. A panic that comes out of it is all that the caller hears.
  fn call(&self, call: impl FnOnce() -> Result<(), StreamError>) {
    match catch_unwind(AssertUnwindSafe(call)) {
      | Ok(Ok(())) => {},
      | Ok(Err(error)) => self.hears(Signal::of(&error)),
      | Err(_) => self.hears(Signal::Panic),
    }
  }

  fn heard(&self) -> Signal {
    *self.0.lock().expect("ear")
  }
}

/// The subscription of a publisher of the user.
struct Listening {
  ear: Ear,
  #[expect(dead_code, reason = "only its destructor matters")]
  value: Brittle,
}

impl Subscription for Listening {
  fn request(&self, _: i64) -> Result<(), StreamError> {
    self.ear.hears(Signal::Demand);
    Ok(())
  }

  fn cancel(&self) -> Result<(), StreamError> {
    self.ear.hears(Signal::Cancellation);
    Ok(())
  }
}

/// A publisher of the user that only keeps its subscriber for the test.
struct Publishing(Shared<Arc<dyn Subscriber<Brittle>>>);

impl Publisher<Brittle> for Publishing {
  fn subscribe(&self, subscriber: Arc<dyn Subscriber<Brittle>>) -> Result<(), StreamError> {
    *self.0.lock().expect("subscriber") = Some(subscriber);
    Ok(())
  }
}

type Handshake = Box<dyn FnOnce() -> Result<(), StreamError> + Send>;

/// A subscriber of the user that keeps its subscription for the test, and refuses every element.
struct Subscribing {
  #[expect(dead_code, reason = "only its destructor matters")]
  value: Brittle,
  subscription: Shared<Arc<dyn Subscription>>,
  handshake: Shared<Handshake>,
}

impl Subscriber<Brittle> for Subscribing {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    *self.subscription.lock().expect("subscription") = Some(subscription);
    let handshake = self.handshake.lock().expect("handshake").take();
    handshake.map_or(Ok(()), |handshake| handshake())
  }

  fn on_next(&self, _: Brittle) -> Result<(), StreamError> {
    Err(failure())
  }

  fn on_error(&self, _: StreamError) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    Ok(())
  }
}

/// The test's hold on the subscriber of a sink.
#[derive(Default)]
struct Consumer {
  subscription: Shared<Arc<dyn Subscription>>,
  handshake: Shared<Handshake>,
}

impl Consumer {
  /// A sink whose subscriber has `value`. The sink is materialized once and keeps nothing.
  fn sink(&self, value: Brittle) -> Sink<Brittle, NotUsed> {
    let subscriber = Subscribing { value, subscription: self.subscription.clone(), handshake: self.handshake.clone() };
    let subscriber = Mutex::new(Some(subscriber));
    Sink::from_subscriber_factory(move || (Arc::new(take(&subscriber)), NotUsed))
  }
}

/// The element waits behind the boundary between two islands.
fn run_waiting_element(stream: &mut Stream) {
  let graph = stream.source().async_boundary().to(stream.sink(0));
  stream.run(&graph);
  stream.send(Act::Give(1));
}

pub(crate) fn input_leaves(stream: &mut Stream) -> Moves {
  run_waiting_element(stream);
  Moves::new(|stream| stream.receive(0, Act::CancelWithoutCause), |stream| stream.signal(0))
}

pub(crate) fn input_fails(stream: &mut Stream) -> Moves {
  run_waiting_element(stream);
  Moves::new(|stream| stream.send(Act::Fail(failure())), |stream| stream.signal(0))
}

pub(crate) fn input_stops(stream: &mut Stream) -> Moves {
  run_waiting_element(stream);
  Moves::new(Stream::stop, |stream| stream.signal(0))
}

/// Runs a publisher that has not answered its subscriber yet.
fn run_publisher(stream: &mut Stream) -> Arc<dyn Subscriber<Brittle>> {
  let subscriber = Shared::default();
  let publisher = Publishing(subscriber.clone());
  let one_slot = Attributes::input_buffer(1, 1).expect("a buffer of one element");
  let graph = Source::from_publisher(Arc::new(publisher)).to(stream.sink(0)).with_attributes(one_slot);
  stream.run(&graph);
  take(&subscriber)
}

/// The publisher gives an element that nobody asked for, while another one fills the buffer.
pub(crate) fn input_overruns(stream: &mut Stream) -> Moves {
  let subscriber = run_publisher(stream);
  let subscription = Listening { ear: Ear::default(), value: Brittle::PLAIN };
  subscriber.on_subscribe(Arc::new(subscription)).expect("a subscription");
  stream.system.rest();
  subscriber.on_next(Brittle::PLAIN).expect("the element that was asked for");
  stream.system.rest();
  let late = stream.journal.value(Value::First);
  Moves::new(
    move |stream| {
      subscriber.on_next(late).expect("the boundary takes every signal");
      stream.system.rest();
    },
    |stream| stream.signal(0),
  )
}

/// Runs a publisher whose subscriber has the first value.
fn run_subscriber(stream: &mut Stream) -> Arc<dyn Subscription> {
  let consumer = Consumer::default();
  let graph = stream.source().to(consumer.sink(stream.journal.value(Value::First)));
  stream.run(&graph);
  drop(graph);
  take(&consumer.subscription)
}

pub(crate) fn publisher_loses_its_subscriber(stream: &mut Stream) -> Moves {
  let subscription = run_subscriber(stream);
  Moves::new(
    move |stream| {
      subscription.cancel().expect("the subscriber leaves");
      stream.system.rest();
    },
    |stream| stream.signal(0),
  )
}

pub(crate) fn publisher_is_refused(stream: &mut Stream) -> Moves {
  let subscription = run_subscriber(stream);
  subscription.request(1).expect("a demand");
  stream.system.rest();
  Moves::new(|stream| stream.send(Act::Give(PLAIN)), |stream| stream.signal(0))
}

/// The publisher fails during the handshake, and the processor keeps the failure until `ending` has ended it.
fn processor_in_handshake(
  stream: &mut Stream,
  ending: fn(&Ear, &dyn Subscription) -> Result<(), StreamError>,
) -> Moves {
  let consumer = Consumer::default();
  let graph = Source::as_subscriber().to_mat(consumer.sink(Brittle::PLAIN), Keep::left);
  let source = stream.run(&graph);
  let (publisher, error) = (source.clone(), stream.journal.error(Value::First));
  let (ear, given) = (Ear::default(), consumer.subscription.clone());
  let leaver = ear.clone();
  let handshake: Handshake = Box::new(move || {
    publisher.on_error(error)?;
    ending(&leaver, &*take(&given))
  });
  *consumer.handshake.lock().expect("handshake") = Some(handshake);
  let subscription = Listening { ear: ear.clone(), value: Brittle::PLAIN };
  let caller = ear.clone();
  Moves::new(move |_| caller.call(|| source.on_subscribe(Arc::new(subscription))), move |_| ear.heard())
}

pub(crate) fn processor_loses_its_subscriber(stream: &mut Stream) -> Moves {
  processor_in_handshake(stream, |ear, subscription| {
    ear.call(|| subscription.cancel());
    Ok(())
  })
}

pub(crate) fn processor_is_refused(stream: &mut Stream) -> Moves {
  processor_in_handshake(stream, |_, _| Err(failure()))
}

/// A source whose publisher comes with the first value before the stream has started.
fn run_early_publisher(stream: &mut Stream) -> Arc<dyn Subscriber<Brittle>> {
  let graph = Source::as_subscriber().to(stream.sink(0));
  let source = graph.run(&stream.system.materializer).expect("a running stream");
  let subscription = Listening { ear: Ear::default(), value: stream.journal.value(Value::First) };
  source.on_subscribe(Arc::new(subscription)).expect("the first publisher");
  source
}

pub(crate) fn processor_ends_early(stream: &mut Stream) -> Moves {
  let source = run_early_publisher(stream);
  let ear = Ear::default();
  let caller = ear.clone();
  Moves::new(move |_| caller.call(|| source.on_complete()), move |_| ear.heard())
}

pub(crate) fn processor_gets_an_early_element(stream: &mut Stream) -> Moves {
  let source = run_early_publisher(stream);
  let ear = Ear::default();
  let caller = ear.clone();
  Moves::new(move |_| caller.call(|| source.on_next(Brittle::PLAIN)), move |_| ear.heard())
}

/// A completed bridge that `end` ends once more, with the first value in the error.
fn end_again(stream: &Stream, end: fn(&FanoutPublisherBridge<Brittle>, StreamError)) -> Moves {
  let bridge = FanoutPublisherBridge::new(1, 1, SubscriptionTimeoutMode::Noop).expect("a bridge");
  bridge.complete_upstream();
  let error = stream.journal.error(Value::First);
  let ear = Ear::default();
  let caller = ear.clone();
  let again = move || {
    end(&bridge, error);
    Ok(())
  };
  Moves::new(move |_| caller.call(again), move |_| ear.heard())
}

pub(crate) fn completed_bridge_fails(stream: &mut Stream) -> Moves {
  end_again(stream, FanoutPublisherBridge::fail_upstream)
}

pub(crate) fn completed_bridge_is_aborted(stream: &mut Stream) -> Moves {
  end_again(stream, FanoutPublisherBridge::abort)
}
