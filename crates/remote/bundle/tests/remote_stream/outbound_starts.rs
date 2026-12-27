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

//! Who may start an outbound stream, while another caller or a shutdown comes between (`Association.scala:77-120`,
//! `766-822`).

use std::{
  future::Future,
  pin::pin,
  sync::{mpsc, Arc, Mutex, Weak},
  task::{Context, Waker},
  thread,
};

use fraktor_actor_kernel::kernel::bytes::byte_string::ByteString;
use fraktor_remote::StdRemoteBundle;
use fraktor_remote_kernel::kernel::artery::outbound::{
  OutboundListener, OutboundOfferError, OutboundStreams, OutboundTransport, TransportKillSwitch, TransportShutdownError,
};
use fraktor_remote_kernel_domain::framing::StreamId;
use fraktor_stream_kernel::{
  async_time::FlowWithContext,
  kernel::{dsl::Flow, error::StreamError, operators::MapStage, traversal::NotUsed},
};

use super::{super::remote_tls::patience, eventually, node::settings, Adaptor, Node};

/// A message that the encoder of a test takes, so that no stream opens a connection.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Message {
  Counted,
  /// The encoder fails, and the stream with it.
  Poison,
  /// Asks whether the queue takes messages.
  Probe,
}

pub(crate) type Streams = Arc<OutboundStreams<Message>>;

/// The streams of an association that may restart once.
pub(crate) fn streams(
  node: &Node,
  switch: &TransportKillSwitch,
  listener: Arc<dyn OutboundListener<Message>>,
  encoder: impl Fn(StreamId) -> Flow<Message, ByteString, NotUsed> + Send + Sync + 'static,
) -> Streams {
  let settings = settings(false, |values| {
    values.outbound_max_restarts = 1;
    values.outbound_restart_timeout = patience() * 100;
  });
  let transport = OutboundTransport::new(node.flows(&settings, None), settings, "127.0.0.1", 1);
  let runs_on = (node.materializer().clone(), node.system().execution_context());
  OutboundStreams::new(transport, switch.clone(), encoder, listener, runs_on, StdRemoteBundle::clock(), false)
}

/// Shows each counted message to `delivered` and sends nothing.
pub(crate) fn swallow(delivered: impl Fn() + Send + Sync + 'static) -> Flow<Message, ByteString, NotUsed> {
  let taken = FlowWithContext::from_tuples(Flow::from_function(|message: (Message, ())| message))
    .try_map(move |message| {
      match message {
        | Message::Counted => delivered(),
        | Message::Poison => return Err(StreamError::from_message("poison")),
        | Message::Probe => {},
      }
      Ok(ByteString::from_array(&[0], 0, 1))
    })
    .filter(|_| false);
  Flow::from_function(|message: Message| (message, ()))
    .via(taken.as_flow())
    .via_stage(MapStage::new(|(frame, ())| frame))
}

#[derive(Default)]
struct Told {
  dropped: Mutex<usize>,
  restarts: Mutex<Vec<StreamId>>,
}

impl OutboundListener<Message> for Told {
  fn dropped(&self, _: StreamId, pending: Vec<Message>) {
    *self.dropped.lock().expect("told") += pending.len();
  }

  fn restarts(&self, stream: StreamId, _: Option<&StreamError>) {
    self.restarts.lock().expect("told").push(stream);
  }

  fn quarantine(&self, reason: String) {
    panic!("{reason}");
  }

  fn terminate(&self, _: StreamId, cause: &StreamError) {
    panic!("{cause}");
  }
}

/// Runs once, when the next stream starts, between the claim and the run of the stream.
type Between = Box<dyn FnOnce(&Streams) + Send>;

/// Runs once, while the next stream materializes, after the last look at the shutdown.
type Materializing = Box<dyn FnOnce() + Send>;

struct Starts {
  streams: Streams,
  told: Arc<Told>,
  switch: TransportKillSwitch,
  /// The streams that somebody has begun to start.
  begun: Arc<Mutex<Vec<StreamId>>>,
  delivered: Arc<Mutex<Vec<StreamId>>>,
  between: Arc<Mutex<Option<Between>>>,
  materializing: Arc<Mutex<Option<Materializing>>>,
}

impl Starts {
  fn new(node: &Node) -> Self {
    let (told, switch) = (Arc::new(Told::default()), TransportKillSwitch::new());
    let (begun, delivered) = (Arc::<Mutex<Vec<_>>>::default(), Arc::<Mutex<Vec<_>>>::default());
    let (between, own) = (Arc::<Mutex<Option<Between>>>::default(), Arc::new(Mutex::new(Weak::new())));
    let materializing = Arc::<Mutex<Option<Materializing>>>::default();
    let encoder = {
      let materializing = Arc::clone(&materializing);
      let (begun, delivered) = (Arc::clone(&begun), Arc::clone(&delivered));
      let (between, own) = (Arc::clone(&between), Arc::clone(&own));
      move |stream| {
        begun.lock().expect("begun").push(stream);
        let act = between.lock().expect("between").take();
        if let Some(act) = act {
          let streams = own.lock().expect("own").upgrade();
          act(&streams.expect("the streams are alive"));
        }
        let delivered = Arc::clone(&delivered);
        let materializing = Arc::clone(&materializing);
        swallow(move || delivered.lock().expect("delivered").push(stream)).map_materialized_value(move |value| {
          let act = materializing.lock().expect("materializing").take();
          if let Some(act) = act {
            act();
          }
          value
        })
      }
    };
    let streams = streams(node, &switch, Arc::clone(&told) as Arc<dyn OutboundListener<Message>>, encoder);
    *own.lock().expect("own") = Arc::downgrade(&streams);
    Self { streams, told, switch, begun, delivered, between, materializing }
  }

  fn during_the_next_start(&self, act: impl FnOnce(&Streams) + Send + 'static) {
    *self.between.lock().expect("between") = Some(Box::new(act));
  }

  fn begun(&self) -> Vec<StreamId> {
    self.begun.lock().expect("begun").clone()
  }

  fn dropped(&self) -> usize {
    *self.told.dropped.lock().expect("told")
  }

  /// Ends the ordinary stream, so that the next message starts it.
  fn make_ordinary_lazy(&self) {
    let restarts = || self.told.restarts.lock().expect("told").len();
    let before = restarts();
    assert!(self.streams.stop_idle(StreamId::Ordinary));
    eventually("the stream does not end", || restarts() > before);
  }

  fn shut_down_during_the_next_start(&self) {
    let switch = self.switch.clone();
    self.during_the_next_start(move |_| assert!(switch.begin_shutdown()));
  }
}

#[test]
fn start_each_stream_once_for_two_callers() {
  let node = Node::start(Adaptor::Std);
  let starts = Starts::new(&node);
  starts.during_the_next_start(|streams| {
    assert_eq!(streams.offer(StreamId::Control, Message::Counted), Ok(()), "a message comes during the start");
    streams.associate().expect("another caller starts the streams");
  });
  starts.streams.associate().expect("running streams");
  starts.streams.associate().expect("the streams run already");
  assert_eq!(starts.begun(), [StreamId::Control, StreamId::Ordinary]);
  eventually("the message is lost", || *starts.delivered.lock().expect("delivered") == [StreamId::Control]);
  // The run that the association knows is the one that takes the messages, so a stop reaches it.
  starts.make_ordinary_lazy();
  assert_eq!(starts.streams.offer(StreamId::Ordinary, Message::Counted), Ok(()));
  eventually("the stream does not start again", || starts.delivered.lock().expect("delivered").len() == 2);
  assert_eq!((starts.begun().len(), starts.dropped()), (3, 0));
}

#[test]
fn start_a_lazy_stream_once_for_two_messages_and_an_associate() {
  let node = Node::start(Adaptor::Std);
  let starts = Starts::new(&node);
  starts.streams.associate().expect("running streams");
  starts.make_ordinary_lazy();
  starts.during_the_next_start(|streams| {
    assert_eq!(streams.offer(StreamId::Ordinary, Message::Counted), Ok(()));
    streams.associate().expect("another caller starts the stream");
  });
  assert_eq!(starts.streams.offer(StreamId::Ordinary, Message::Counted), Ok(()));
  eventually("a message is lost", || starts.delivered.lock().expect("delivered").len() == 2);
  assert_eq!(starts.begun(), [StreamId::Control, StreamId::Ordinary, StreamId::Ordinary]);
}

#[test]
fn run_no_lazy_stream_when_the_shutdown_comes_first() {
  let node = Node::start(Adaptor::Std);
  let starts = Starts::new(&node);
  starts.streams.associate().expect("running streams");
  starts.make_ordinary_lazy();
  starts.shut_down_during_the_next_start();
  assert_eq!(starts.streams.offer(StreamId::Ordinary, Message::Counted), Ok(()), "it came before the shutdown");
  assert_eq!(starts.dropped(), 1, "the stream runs after the shutdown has begun");
  let refused = starts.streams.offer(StreamId::Ordinary, Message::Counted);
  assert_eq!(refused, Err((OutboundOfferError::ShuttingDown, Message::Counted)));
  assert_eq!(*starts.told.restarts.lock().expect("told"), [StreamId::Ordinary], "it does not start again");
}

#[test]
fn keep_the_messages_of_streams_that_could_not_start() {
  let node = Node::start(Adaptor::Std);
  let starts = Starts::new(&node);
  assert_eq!(starts.streams.offer(StreamId::Control, Message::Counted), Ok(()));
  assert_eq!(starts.streams.offer(StreamId::Ordinary, Message::Counted), Ok(()));
  starts.shut_down_during_the_next_start();
  let refusal = starts.streams.associate().expect_err("the transport shuts down");
  assert!(refusal.downcast_ref::<TransportShutdownError>().is_some(), "{refusal}");
  assert_eq!((starts.begun(), starts.dropped()), (vec![StreamId::Control], 0));
  starts.streams.remove();
  assert_eq!(starts.dropped(), 2);
}

/// Holds the start that `call` makes and shuts the transport down meanwhile. The end of the streams has to wait for
/// the start, and for the run that comes out of it.
fn expect_the_end_to_wait_for_a_start(node: &Node, starts: &Starts, is_materializing: bool, call: fn(&Streams)) {
  let (held, holds) = mpsc::channel();
  let (release, released) = mpsc::channel();
  let hold = move || {
    held.send(()).expect("the test waits");
    released.recv_timeout(patience()).expect("the test lets the stream start");
  };
  if is_materializing {
    *starts.materializing.lock().expect("materializing") = Some(Box::new(hold));
  } else {
    starts.during_the_next_start(move |_| hold());
  }
  let runs_already = !starts.begun().is_empty();
  let streams = Arc::clone(&starts.streams);
  let caller = thread::spawn(move || call(&streams));
  holds.recv_timeout(patience()).expect("a stream starts");

  assert!(starts.switch.begin_shutdown());
  starts.switch.abort_streams();
  if runs_already {
    // Only the start is left to wait for when the control stream has ended.
    eventually("the control stream runs", || starts.streams.offer(StreamId::Control, Message::Probe).is_err());
  }
  let mut completed = pin!(starts.streams.streams_completed());
  let is_ready = completed.as_mut().poll(&mut Context::from_waker(Waker::noop())).is_ready();
  assert!(!is_ready, "the streams have completed while one starts (materializing: {is_materializing})");
  release.send(()).expect("the start waits");
  node.block_on(completed);
  caller.join().expect("the call");
}

#[test]
fn wait_for_a_first_start_at_the_shutdown() {
  let node = Node::start(Adaptor::Std);
  for is_materializing in [false, true] {
    let starts = Starts::new(&node);
    expect_the_end_to_wait_for_a_start(&node, &starts, is_materializing, |streams| drop(streams.associate()));
  }
}

#[test]
fn wait_for_a_lazy_start_at_the_shutdown() {
  let node = Node::start(Adaptor::Std);
  for is_materializing in [false, true] {
    let starts = Starts::new(&node);
    starts.streams.associate().expect("running streams");
    starts.make_ordinary_lazy();
    expect_the_end_to_wait_for_a_start(&node, &starts, is_materializing, |streams| {
      assert_eq!(streams.offer(StreamId::Ordinary, Message::Counted), Ok(()), "it came before the shutdown");
    });
  }
}
