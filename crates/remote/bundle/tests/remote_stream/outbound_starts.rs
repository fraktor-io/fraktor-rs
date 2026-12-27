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

use fraktor_actor_port::ExecutionFailure;
use std::{
  future::Future,
  pin::pin,
  sync::{mpsc, Arc, Mutex, Weak},
  task::{Context, Waker},
  thread,
  time::Duration,
};

use fraktor_actor_kernel::kernel::{actor::scheduler::TaskExecutor, bytes::byte_string::ByteString};
use fraktor_remote::StdRemoteBundle;
use fraktor_remote_kernel::kernel::artery::{
  artery_settings::ArterySettings,
  outbound::{
    OutboundListener, OutboundOfferError, OutboundStreams, OutboundTransport, TransportKillSwitch,
    TransportShutdownError,
  },
  tcp::ConnectionFlows,
};
use fraktor_remote_kernel_domain::{association_state::OutboundSendDecision, framing::StreamId};
use fraktor_stream_kernel::{
  async_time::FlowWithContext,
  kernel::{dsl::Flow, error::StreamError, operators::MapStage, traversal::NotUsed},
};

use super::{super::remote_tls::patience, eventually, node::settings, Adaptor, Node};

pub(crate) const CONTROL_QUEUE: usize = OutboundSendDecision::CONTROL_QUEUE_INDEX;
/// The queue of the first ordinary lane.
pub(crate) const ORDINARY_QUEUE: usize = OutboundSendDecision::ORDINARY_QUEUE_INDEX;

/// A message for the encoder of a test.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Message {
  Counted = 1,
  /// The same for the second lane of the ordinary stream.
  Later,
  /// The encoder fails, and the stream with it.
  Poison,
  /// Asks whether the queue takes messages.
  Probe,
}

impl Message {
  /// The frame of the message.
  pub(crate) const fn payload(self) -> [u8; 1] {
    [self as u8]
  }
}

pub(crate) type Streams = Arc<OutboundStreams<Message>>;

/// The streams of an association with `lanes` ordinary lanes that may restart once. `executor` hears their ends.
///
/// `flows` makes the connections of these settings.
pub(crate) fn streams_over(
  flows: impl FnOnce(&ArterySettings) -> ConnectionFlows,
  node: &Node,
  lanes: usize,
  executor: Arc<dyn TaskExecutor>,
  switch: &TransportKillSwitch,
  listener: Arc<dyn OutboundListener<Message>>,
  encoder: impl Fn(StreamId) -> Flow<Message, ByteString, NotUsed> + Send + Sync + 'static,
) -> Streams {
  let settings = settings(false, |values| {
    values.outbound_max_restarts = 1;
    values.outbound_lanes = lanes;
    values.outbound_restart_timeout = patience() * 100;
    values.outbound_restart_backoff = Duration::from_millis(1);
  });
  let transport = OutboundTransport::new(flows(&settings), settings, "127.0.0.1", 1);
  let runs_on = (node.materializer().clone(), executor);
  OutboundStreams::new(transport, switch.clone(), encoder, listener, runs_on, StdRemoteBundle::clock(), false)
}

/// Streams that open no connection, because `encoder` keeps every message.
fn streams(
  node: &Node,
  lanes: usize,
  executor: Arc<dyn TaskExecutor>,
  switch: &TransportKillSwitch,
  listener: Arc<dyn OutboundListener<Message>>,
  encoder: impl Fn(StreamId) -> Flow<Message, ByteString, NotUsed> + Send + Sync + 'static,
) -> Streams {
  streams_over(|settings| node.flows(settings, None), node, lanes, executor, switch, listener, encoder)
}

/// Sends the payload of each message that `sends` chooses.
pub(crate) fn encode(sends: impl Fn(Message) -> bool + Send + Sync + 'static) -> Flow<Message, ByteString, NotUsed> {
  let taken = FlowWithContext::from_tuples(Flow::from_function(|message: (Message, ())| message))
    .try_map(move |message| {
      if message == Message::Poison {
        return Err(StreamError::from_message("poison"));
      }
      Ok(if sends(message) { ByteString::from_array(&message.payload(), 0, 1) } else { ByteString::default() })
    })
    .filter(|frame| !frame.is_empty());
  Flow::from_function(|message: Message| (message, ()))
    .via(taken.as_flow())
    .via_stage(MapStage::new(|(frame, ())| frame))
}

/// Shows each counted message to `delivered` and sends nothing.
fn swallow(delivered: impl Fn(Message) + Send + Sync + 'static) -> Flow<Message, ByteString, NotUsed> {
  encode(move |message| {
    if matches!(message, Message::Counted | Message::Later) {
      delivered(message);
    }
    false
  })
}

#[derive(Default)]
struct Told {
  dropped: Mutex<usize>,
  restarts: Mutex<Vec<StreamId>>,
  terminations: Mutex<Vec<StreamId>>,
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

  fn terminate(&self, stream: StreamId, _: &StreamError) {
    self.terminations.lock().expect("told").push(stream);
  }
}

type Task = Box<dyn FnOnce() + Send>;

/// Holds the news of the ends of the streams back, until the test releases them.
struct Held {
  executor: Arc<dyn TaskExecutor>,
  /// `None` when nothing is held any more.
  tasks: Mutex<Option<Vec<Task>>>,
}

impl Held {
  fn count(&self) -> usize {
    self.tasks.lock().expect("tasks").as_ref().map_or(0, Vec::len)
  }

  fn release(&self) {
    let tasks = self.tasks.lock().expect("tasks").take();
    tasks.into_iter().flatten().for_each(|task| self.executor.execute(task));
  }
}

impl TaskExecutor for Held {
  fn execute(&self, task: Task) -> Result<(), ExecutionFailure> {
    if let Some(tasks) = self.tasks.lock().expect("tasks").as_mut() {
      tasks.push(task);
      return Ok(());
    }
    self.executor.execute(task)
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
    Self::heard_by(node, 1, node.system().execution_context())
  }

  fn heard_by(node: &Node, lanes: usize, executor: Arc<dyn TaskExecutor>) -> Self {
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
        swallow(move |_| delivered.lock().expect("delivered").push(stream)).map_materialized_value(move |value| {
          let act = materializing.lock().expect("materializing").take();
          if let Some(act) = act {
            act();
          }
          value
        })
      }
    };
    let streams =
      streams(node, lanes, executor, &switch, Arc::clone(&told) as Arc<dyn OutboundListener<Message>>, encoder);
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
    assert_eq!(streams.offer(CONTROL_QUEUE, Message::Counted), Ok(()), "a message comes during the start");
    streams.associate().expect("another caller starts the streams");
  });
  starts.streams.associate().expect("running streams");
  starts.streams.associate().expect("the streams run already");
  assert_eq!(starts.begun(), [StreamId::Control, StreamId::Ordinary]);
  eventually("the message is lost", || *starts.delivered.lock().expect("delivered") == [StreamId::Control]);
  // The run that the association knows is the one that takes the messages, so a stop reaches it.
  starts.make_ordinary_lazy();
  assert_eq!(starts.streams.offer(ORDINARY_QUEUE, Message::Counted), Ok(()));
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
    assert_eq!(streams.offer(ORDINARY_QUEUE, Message::Counted), Ok(()));
    streams.associate().expect("another caller starts the stream");
  });
  assert_eq!(starts.streams.offer(ORDINARY_QUEUE, Message::Counted), Ok(()));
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
  assert_eq!(starts.streams.offer(ORDINARY_QUEUE, Message::Counted), Ok(()), "it came before the shutdown");
  assert_eq!(starts.dropped(), 1, "the stream runs after the shutdown has begun");
  let refused = starts.streams.offer(ORDINARY_QUEUE, Message::Counted);
  assert_eq!(refused, Err((OutboundOfferError::ShuttingDown, Message::Counted)));
  assert_eq!(*starts.told.restarts.lock().expect("told"), [StreamId::Ordinary], "it does not start again");
}

#[test]
fn keep_the_messages_of_streams_that_could_not_start() {
  let node = Node::start(Adaptor::Std);
  let starts = Starts::new(&node);
  assert_eq!(starts.streams.offer(CONTROL_QUEUE, Message::Counted), Ok(()));
  assert_eq!(starts.streams.offer(ORDINARY_QUEUE, Message::Counted), Ok(()));
  starts.shut_down_during_the_next_start();
  let refusal = starts.streams.associate().expect_err("the transport shuts down");
  assert!(refusal.downcast_ref::<TransportShutdownError>().is_some(), "{refusal}");
  assert_eq!((starts.begun(), starts.dropped()), (vec![StreamId::Control], 0));
  starts.streams.remove();
  assert_eq!(starts.dropped(), 2);
}

/// The stream may restart once. The first failure counts, although the stream becomes idle before the association
/// hears of the failure.
#[test]
fn count_a_failure_that_comes_before_an_idle_stop() {
  let node = Node::start(Adaptor::Std);
  let held = Arc::new(Held { executor: node.system().execution_context(), tasks: Mutex::new(Some(Vec::new())) });
  let starts = Starts::heard_by(&node, 1, Arc::clone(&held) as Arc<dyn TaskExecutor>);
  starts.streams.associate().expect("running streams");
  assert_eq!(starts.streams.offer(ORDINARY_QUEUE, Message::Poison), Ok(()));
  eventually("the stream does not fail", || held.count() > 0);
  let is_stopped = starts.streams.stop_idle(StreamId::Ordinary);
  held.release();
  let restarts = || starts.told.restarts.lock().expect("told").len();
  let terminations = || starts.told.terminations.lock().expect("told").clone();
  eventually("the stream does not end", || restarts() == 1);

  assert_eq!(starts.streams.offer(ORDINARY_QUEUE, Message::Poison), Ok(()), "it starts the stream");
  eventually("the stream does not end again", || restarts() == 2 || !terminations().is_empty());
  assert_eq!(terminations(), [StreamId::Ordinary], "the first failure does not count");
  assert!(!is_stopped, "there is nothing to stop");
}

/// One lane that fails ends the others, and the failure counts once. The next message for the first lane starts them
/// all, and no other message does.
#[test]
fn end_all_lanes_with_the_one_that_fails() {
  let node = Node::start(Adaptor::Std);
  let starts = Starts::heard_by(&node, 3, node.system().execution_context());
  let lanes = [ORDINARY_QUEUE, ORDINARY_QUEUE + 1, ORDINARY_QUEUE + 2];
  let deliver = |lane| assert_eq!(starts.streams.offer(lane, Message::Counted), Ok(()), "{lane}");
  let delivered = || starts.delivered.lock().expect("delivered").len();
  deliver(lanes[1]);
  starts.streams.associate().expect("running streams");
  lanes.into_iter().for_each(deliver);
  eventually("a message is lost", || delivered() == 4);

  assert_eq!(starts.streams.offer(lanes[1], Message::Poison), Ok(()));
  eventually("the stream does not end", || !starts.told.restarts.lock().expect("told").is_empty());
  for lane in &lanes[1..] {
    let refused = || starts.streams.offer(*lane, Message::Probe);
    eventually("a lane goes on", || refused() == Err((OutboundOfferError::Stopped, Message::Probe)));
  }
  assert_eq!(starts.begun(), [StreamId::Control, StreamId::Ordinary], "a later lane starts the stream");

  lanes.into_iter().for_each(deliver);
  eventually("a message is lost", || delivered() == 7);
  assert_eq!(starts.begun(), [StreamId::Control, StreamId::Ordinary, StreamId::Ordinary]);
  assert_eq!(*starts.told.restarts.lock().expect("told"), [StreamId::Ordinary]);

  // The stream may restart once.
  assert_eq!(starts.streams.offer(lanes[2], Message::Poison), Ok(()));
  eventually("the failure does not count", || *starts.told.terminations.lock().expect("told") == [StreamId::Ordinary]);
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
    eventually("the control stream runs", || starts.streams.offer(CONTROL_QUEUE, Message::Probe).is_err());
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
      assert_eq!(streams.offer(ORDINARY_QUEUE, Message::Counted), Ok(()), "it came before the shutdown");
    });
  }
}
